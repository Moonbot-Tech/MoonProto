use super::protocol_core::ProtocolCore;
use super::*;
use crate::protocol::wide::{self, Transfers};

impl Client {
    fn wide_state(&mut self) -> &mut Transfers {
        self.transport.wide.get_or_insert_with(|| Box::new(Transfers::new(self.ack_session32_value)))
    }
}

impl ProtocolCore<'_> {
    pub(crate) fn enqueue_wide(&mut self, item: &mut SendItem, now: i64) {
        let (cmd, compressed) = Client::maybe_compress(item.cmd, &item.data);
        let bytes = match compressed {
            std::borrow::Cow::Borrowed(_) => std::mem::take(&mut item.data),
            std::borrow::Cow::Owned(bytes) => bytes,
        };
        // Requests are not replies: only the responder announces a RequestUID.
        if let Err(rejected) = self.client.wide_state().enqueue(wide::Queued { cmd, bytes, request_uid: 0 }, now) {
            // A rejected request will never have a reply. Drop its waiter immediately.
            let raw = if item.data.is_empty() { &rejected.bytes } else { &item.data };
            if item.cmd == Command::API.to_byte() {
                if let Some(uid) = engine_request_uid(raw) {
                    match engine_request_method(raw) {
                        Some(EngineMethod::Backtest) => self.client.pending_api.api_pending.remove(uid),
                        Some(EngineMethod::RequestCandlesData) => {
                            if let Some(pending) = self.client.pending_api.pending_candles.remove(&uid) {
                                let _ = pending.sender.send(Err("local Wide outgoing queue is full".into()));
                            }
                        }
                        _ => {}
                    }
                }
            }
            log::warn!(target: "moonproto::client", "Wide outgoing queue is full");
        }
    }

    pub(crate) fn on_wide_packet(&mut self, cmd: Command, payload: &[u8], now: i64, mode: &mut RunMode<'_>) {
        if !self.client.authorized {
            return;
        }
        let mut delivered = None;
        let mut progress = None;
        let mut reply = None;
        let wide = self.client.wide_state();
        match cmd {
            Command::WideData => {
                if let Some(h) = wide::DataHeader::read(payload) {
                    (delivered, progress) = wide.receive_data(h, &payload[5..], now);
                }
            }
            Command::WideACK => {
                if let Some(ack) = wide::Ack::read(payload) {
                    wide.apply_ack(&ack, now);
                }
            }
            Command::WideReplyTo => {
                if let Some(r) = wide::ReplyTo::read(payload) {
                    progress = wide.receive_reply_to(r, now);
                }
            }
            Command::WideReplace => {
                if let Some(r) = wide::Replace::read(payload) {
                    reply = wide.receive_replace(r, now);
                }
            }
            Command::WideReplaceAck => {
                if let Some(ack) = wide::ReplaceAck::read(payload) {
                    wide.apply_replace_ack(ack, now);
                }
            }
            _ => unreachable!(),
        }
        if let Some(reply) = reply {
            let mut frame = std::mem::take(&mut self.client.transport.wide_frame_buf);
            frame.clear();
            reply.write(&mut frame);
            self.client.send_raw_packet(Command::WideReplaceAck, &frame);
            self.client.transport.wide_frame_buf = frame;
        }
        if let Some((uid, at)) = progress {
            if let Some(pending) = self.client.pending_api.pending_candles.get(&uid) {
                pending.progress.mark_fragment(at);
            }
            if let Some(pending) = self.client.pending_api.pending_market_history.get(&uid) {
                pending.progress.mark_fragment(at);
            }
            if let Ok(at) = u64::try_from(at) {
                mode.dispatcher.order_line_requests.on_progress(uid, self.client._start + Duration::from_millis(at));
                mode.dispatcher.report_charts.on_progress(uid, self.client._start + Duration::from_millis(at));
            }
        }
        if let Some(bytes) = delivered {
            let Some(cipher) = self.client.recv.data_read_state.decode_cipher.as_ref() else {
                return;
            };
            let wide = self.client.transport.wide.as_mut().unwrap();
            let Some((mut inner, mut decoded, _)) =
                crypted::decrypt_command_owned_on_path(cipher, bytes.into(), &mut wide.slider, true)
            else {
                return;
            };
            if inner & COMPRESSED_FLAG != 0 {
                inner &= 0x7f;
                let Some(bytes) = compression::mp_decompress(&decoded) else {
                    return;
                };
                decoded = bytes.into();
            }
            self.finish_decoded_command(inner, decoded, now, None, mode);
        }
    }

    pub(crate) fn pump_bulk(&mut self, now: i64) {
        if let Some(wide) = self.client.transport.wide.as_mut() {
            wide.cleanup(now);
        }
        let wide_pending = self.client.transport.wide.as_ref().is_some_and(|w| w.has_work());
        if self.client.sending.is_empty() && !wide_pending {
            return;
        }
        let mixed = !self.client.sending.is_empty()
            && self.client.transport.wide.as_ref().is_some_and(|w| w.sending_count() > 0);
        let mut rate = self.client.can_send_rate;
        if mixed {
            rate += rate / 5;
        }
        let cycle = self.client.actual_sleep_time.clamp(5.0, 15.0);
        let limit =
            self.client.transport.bulk_budget.available(now, rate, (f64::from(rate) * cycle / 1000.0).round() as usize);
        if limit == 0 {
            return;
        }
        let sliced_limit = if mixed {
            ((5 * limit as i64 + self.client.transport.sliced_balance) / 12).clamp(0, limit as i64) as usize
        } else {
            0
        };
        let mut sent_sliced = self.pump_sliced(now, sliced_limit);
        let wide_limit = limit.saturating_sub(sent_sliced);
        let sent_wide = if wide_pending { self.pump_wide(now, wide_limit) } else { 0 };
        if mixed && sent_sliced >= sliced_limit && sent_wide >= wide_limit {
            self.client.transport.sliced_balance += 5 * sent_wide as i64 - 7 * sent_sliced as i64;
        } else {
            self.client.transport.sliced_balance = 0;
        }
        if sent_sliced >= sliced_limit && sent_sliced + sent_wide < limit {
            sent_sliced += self.pump_sliced(now, limit - sent_sliced - sent_wide);
        }
        self.client.transport.bulk_budget.sent(sent_sliced + sent_wide);
        if sent_sliced + sent_wide >= (limit as f64 * 0.8).round() as usize {
            self.client.used_sliced_limit = true;
        }
    }

    fn pump_wide(&mut self, now: i64, budget: usize) -> usize {
        if !self.client.authorized || budget == 0 {
            return 0;
        }
        let block_bytes = usize::from(self.client.actual_pmtu).saturating_sub(15 + 5).min(wide::MAX_BLOCK_BYTES);
        let fallback = if (now - self.client.last_online).abs() < 3000 { 1200 - 15 - 5 } else { 0 };
        let retry_ms = 100.max((self.client.round_trip_delay as f64 * self.client.trip_delay_k + 10.0).round() as i64);
        let mut sent = 0;
        let mut controls = true;
        let mut admit = true;
        let mut frame = std::mem::take(&mut self.client.transport.wide_frame_buf);
        while sent < budget {
            frame.clear();
            let session = self.client.ack_session32_value;
            let wide = self.client.transport.wide.as_mut().unwrap();
            debug_assert_eq!(wide.session, session);
            if !wide.has_work() {
                break;
            }
            if admit {
                admit = false;
                if let Some(source) = wide.take_ready() {
                    wide.msg_counter += 1;
                    let msg_num = wide.msg_counter | wide::MSG_BIT;
                    let mut plaintext = Vec::with_capacity(12 + source.bytes.len());
                    plaintext.extend_from_slice(&rand::random::<u16>().to_le_bytes());
                    plaintext.extend_from_slice(&msg_num.to_le_bytes());
                    plaintext.push(source.cmd);
                    plaintext.push(0);
                    plaintext.extend_from_slice(&source.bytes);
                    let cipher = self.client.encode_cipher.as_ref().expect("authorized Wide session has encode key");
                    let encrypted = crypto::encrypt_with_cipher(cipher, &plaintext, &[]);
                    if wide.try_send(encrypted, block_bytes, now, source.request_uid).is_err() {
                        log::warn!(target: "moonproto::client", "Wide object could not enter the active transfer window");
                    }
                    continue;
                }
            }
            let cmd = if controls {
                if let Some(ack) = wide.next_ack() {
                    ack.write(&mut frame);
                    Some(Command::WideACK)
                } else if let Some(reply) = wide.next_reply_to(now) {
                    reply.write(&mut frame);
                    Some(Command::WideReplyTo)
                } else if let Some(r) = wide.next_replace(now, retry_ms) {
                    r.write(&mut frame);
                    Some(Command::WideReplace)
                } else {
                    None
                }
            } else {
                None
            };
            let cmd = if let Some(cmd) = cmd {
                cmd
            } else if wide.next_data(now, retry_ms, block_bytes, fallback, &mut frame) {
                controls = false;
                Command::WideData
            } else {
                break;
            };
            sent += 15 + frame.len();
            self.client.send_raw_packet(cmd, &frame);
        }
        self.client.transport.wide_frame_buf = frame;
        sent
    }
}
