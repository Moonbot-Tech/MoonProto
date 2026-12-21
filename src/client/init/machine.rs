//! Runtime-owned, non-blocking Init state machine.
//!
//! [`RuntimeInitMachine`] drives the same one-time spine as the test-only
//! linear `run_init_sequence`, but as a poll-based state machine that yields
//! back to the runtime loop between steps instead of blocking. The per-step
//! Engine API helpers it calls live in [`super::steps`].

use super::*;

pub(crate) enum RuntimeInitPoll {
    Pending { changed: bool },
    Ready(InitResult),
    Failed(ConnectError),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RuntimeInitStatus {
    pub(crate) current_step: Option<InitStep>,
    pub(crate) completed_steps: InitStepSet,
    pub(crate) current_step_retries: u32,
    pub(crate) total_retries: u32,
}

pub(crate) struct RuntimeInitMachine {
    cfg: InitConfig,
    started: Instant,
    init_started_at: Instant,
    connect_timeout: Duration,
    timeouts: InitTimeouts,
    phase: RuntimeInitPhase,
    result: InitResult,
    waiting_update: bool,
    base_errors_before: usize,
    auth_block_errors_before: usize,
    base_status: CriticalInitStatus,
    auth_status: CriticalInitStatus,
    strategy_schema: Option<PendingStrategySchemaStep>,
    completed_steps: InitStepSet,
    attempted_steps: InitStepSet,
    retry_counts: [u32; InitStep::COUNT],
    total_retries: u32,
}

enum RuntimeInitPhase {
    WaitAuthorized,
    ServerUpdateAuthWait {
        waits_done: u8,
        next_at: Instant,
    },
    SendBaseCheck {
        attempt: BaseAttempt,
    },
    WaitBaseCheck {
        attempt: BaseAttempt,
        pending: PendingEngineInit,
    },
    BaseUpdateRetryPause {
        next_retry: u8,
        next_at: Instant,
    },
    SendAuthCheck {
        attempt: AuthAttempt,
    },
    WaitAuthCheck {
        attempt: AuthAttempt,
        pending: PendingEngineInit,
    },
    InitAuthRetryPause {
        next_at: Instant,
    },
    SendGetMarketsList,
    WaitGetMarketsList {
        pending: PendingEngineInit,
    },
    SendUpdateMarketsList,
    WaitUpdateMarketsList {
        pending: PendingEngineInit,
    },
    WaitStrategySchema,
    SendStartupState,
    WaitStartupState {
        pending: PendingEngineInit,
    },
    PostInit,
    PostInitFlush {
        until: Instant,
    },
    Done,
}

enum RequiredEngineResponsePoll {
    Pending,
    Response(EngineResponse),
    Timeout,
}

#[derive(Clone, Copy)]
enum BaseAttempt {
    First,
    UpdateRetry { retry_no: u8 },
    InitRetry,
}

#[derive(Clone, Copy)]
enum AuthAttempt {
    First,
    InitRetry,
}

impl RuntimeInitMachine {
    pub(crate) fn new(cfg: ConnectConfig, dispatcher: &mut crate::events::EventDispatcher) -> Self {
        if let Some(initial) = cfg.init.initial_strategies.as_ref() {
            dispatcher.set_local_strategy_epoch(initial.epoch);
            dispatcher.set_local_strategies(&initial.strategies);
        }
        let now = Instant::now();
        let timeouts = InitTimeouts::new(cfg.init.step_timeout);
        Self {
            connect_timeout: cfg.connect_timeout,
            timeouts,
            cfg: cfg.init,
            started: now,
            init_started_at: now,
            phase: RuntimeInitPhase::WaitAuthorized,
            result: InitResult::default(),
            waiting_update: false,
            base_errors_before: 0,
            auth_block_errors_before: 0,
            base_status: CriticalInitStatus::Skipped,
            auth_status: CriticalInitStatus::Skipped,
            strategy_schema: None,
            completed_steps: InitStepSet::default(),
            attempted_steps: InitStepSet::default(),
            retry_counts: [0; InitStep::COUNT],
            total_retries: 0,
        }
    }

    pub(crate) fn startup_status(&self) -> RuntimeInitStatus {
        let current_step = self.current_step();
        RuntimeInitStatus {
            current_step,
            completed_steps: self.completed_steps,
            current_step_retries: current_step.map_or(0, |step| self.retry_counts[step as usize]),
            total_retries: self.total_retries,
        }
    }

    fn current_step(&self) -> Option<InitStep> {
        match self.phase {
            RuntimeInitPhase::WaitAuthorized => None,
            RuntimeInitPhase::ServerUpdateAuthWait { .. }
            | RuntimeInitPhase::SendBaseCheck { .. }
            | RuntimeInitPhase::WaitBaseCheck { .. }
            | RuntimeInitPhase::BaseUpdateRetryPause { .. } => Some(InitStep::BaseCheck),
            RuntimeInitPhase::SendAuthCheck { .. }
            | RuntimeInitPhase::WaitAuthCheck { .. }
            | RuntimeInitPhase::InitAuthRetryPause { .. } => Some(InitStep::AuthCheck),
            RuntimeInitPhase::SendGetMarketsList | RuntimeInitPhase::WaitGetMarketsList { .. } => {
                Some(InitStep::GetMarketsList)
            }
            RuntimeInitPhase::SendUpdateMarketsList
            | RuntimeInitPhase::WaitUpdateMarketsList { .. } => Some(InitStep::UpdateMarketsList),
            RuntimeInitPhase::WaitStrategySchema => Some(InitStep::StrategySchema),
            RuntimeInitPhase::SendStartupState | RuntimeInitPhase::WaitStartupState { .. } => Some(InitStep::CoreStartupState),
            RuntimeInitPhase::PostInit | RuntimeInitPhase::PostInitFlush { .. } => {
                Some(InitStep::PostInitFlush)
            }
            RuntimeInitPhase::Done => None,
        }
    }

    fn mark_completed(&mut self, step: InitStep) {
        self.completed_steps.insert(step);
    }

    fn record_attempt(&mut self, step: InitStep) {
        if self.attempted_steps.contains(step) {
            let count = &mut self.retry_counts[step as usize];
            *count = count.saturating_add(1);
            self.total_retries = self.total_retries.saturating_add(1);
        } else {
            self.attempted_steps.insert(step);
        }
    }

    pub(crate) fn poll(
        &mut self,
        client: &mut Client,
        dispatcher: &mut crate::events::EventDispatcher,
    ) -> RuntimeInitPoll {
        if client.shutdown_requested() {
            client.disconnect();
            return RuntimeInitPoll::Failed(ConnectError::Canceled);
        }

        let mut changed = false;
        loop {
            let phase = std::mem::replace(&mut self.phase, RuntimeInitPhase::Done);
            match phase {
                RuntimeInitPhase::WaitAuthorized => {
                    if client.is_authorized() {
                        self.init_started_at = Instant::now();
                        self.waiting_update = client.take_server_update_sent();
                        self.auth_block_errors_before = self.result.errors.len();
                        self.base_errors_before = self.result.errors.len();
                        self.phase = if self.waiting_update {
                            RuntimeInitPhase::ServerUpdateAuthWait {
                                waits_done: 0,
                                next_at: Instant::now(),
                            }
                        } else {
                            RuntimeInitPhase::SendBaseCheck {
                                attempt: BaseAttempt::First,
                            }
                        };
                        continue;
                    }
                    if timeout_remaining(self.started, self.connect_timeout).is_none() {
                        self.phase = RuntimeInitPhase::Done;
                        return RuntimeInitPoll::Failed(ConnectError::ConnectTimedOut {
                            timeout: self.connect_timeout,
                        });
                    }
                    self.phase = RuntimeInitPhase::WaitAuthorized;
                    return RuntimeInitPoll::Pending { changed };
                }
                RuntimeInitPhase::ServerUpdateAuthWait {
                    mut waits_done,
                    mut next_at,
                } => {
                    if client.is_authorized()
                        || waits_done >= DELPHI_BASE_CHECK_UPDATE_AUTH_WAITS as u8
                    {
                        self.phase = RuntimeInitPhase::SendBaseCheck {
                            attempt: BaseAttempt::First,
                        };
                        continue;
                    }
                    let now = Instant::now();
                    if now >= next_at {
                        waits_done = waits_done.saturating_add(1);
                        next_at =
                            now + Duration::from_millis(DELPHI_BASE_CHECK_UPDATE_AUTH_WAIT_MS);
                    }
                    self.phase = RuntimeInitPhase::ServerUpdateAuthWait {
                        waits_done,
                        next_at,
                    };
                    return RuntimeInitPoll::Pending { changed };
                }
                RuntimeInitPhase::SendBaseCheck { attempt } => {
                    self.record_attempt(InitStep::BaseCheck);
                    client.subscriptions.subscription_registry.lock().logs_sub = Some(self.cfg.subscribe_logs);
                    let pending = begin_engine_init_step(
                        client,
                        crate::commands::engine_request::base_check(Some(self.cfg.subscribe_logs)),
                        self.timeouts.base_auth,
                    );
                    self.phase = RuntimeInitPhase::WaitBaseCheck { attempt, pending };
                    continue;
                }
                RuntimeInitPhase::WaitBaseCheck {
                    attempt,
                    mut pending,
                } => match poll_engine_init_step(client, &mut pending) {
                    PendingEnginePoll::Pending => {
                        self.phase = RuntimeInitPhase::WaitBaseCheck { attempt, pending };
                        return RuntimeInitPoll::Pending { changed };
                    }
                    PendingEnginePoll::Response(resp) => {
                        let status = self.apply_base_check_response(client, resp);
                        if matches!(attempt, BaseAttempt::InitRetry) && !status.is_ok() {
                            self.phase = RuntimeInitPhase::Done;
                            return RuntimeInitPoll::Failed(ConnectError::from(status.final_error("BaseCheck").unwrap()));
                        }
                        if status.is_ok() {
                            self.mark_completed(InitStep::BaseCheck);
                            fire_init_step(client, "BaseCheck", self.init_started_at);
                            self.ensure_strategy_schema_started(client, dispatcher);
                        }
                        match attempt {
                            BaseAttempt::First => {
                                self.base_status = status;
                                if self.waiting_update && !self.base_status.is_ok() {
                                    self.phase = RuntimeInitPhase::BaseUpdateRetryPause {
                                        next_retry: 1,
                                        next_at: Instant::now()
                                            + Duration::from_millis(
                                                DELPHI_BASE_CHECK_UPDATE_RETRY_PAUSE_MS,
                                            ),
                                    };
                                } else if self.base_status.is_ok() {
                                    self.phase = RuntimeInitPhase::SendAuthCheck {
                                        attempt: AuthAttempt::First,
                                    };
                                } else {
                                    self.auth_status = CriticalInitStatus::Skipped;
                                    self.phase = RuntimeInitPhase::InitAuthRetryPause {
                                        next_at: Instant::now()
                                            + Duration::from_millis(
                                                DELPHI_INIT_AUTH_RETRY_PAUSE_MS,
                                            ),
                                    };
                                }
                                continue;
                            }
                            BaseAttempt::UpdateRetry { retry_no } => {
                                self.base_status = status;
                                if self.base_status.is_ok() {
                                    self.result.errors.truncate(self.base_errors_before);
                                    self.phase = RuntimeInitPhase::SendAuthCheck {
                                        attempt: AuthAttempt::First,
                                    };
                                } else if retry_no < DELPHI_BASE_CHECK_UPDATE_RETRIES as u8 {
                                    self.phase = RuntimeInitPhase::BaseUpdateRetryPause {
                                        next_retry: retry_no + 1,
                                        next_at: Instant::now()
                                            + Duration::from_millis(
                                                DELPHI_BASE_CHECK_UPDATE_RETRY_PAUSE_MS,
                                            ),
                                    };
                                } else {
                                    self.auth_status = CriticalInitStatus::Skipped;
                                    self.phase = RuntimeInitPhase::InitAuthRetryPause {
                                        next_at: Instant::now()
                                            + Duration::from_millis(
                                                DELPHI_INIT_AUTH_RETRY_PAUSE_MS,
                                            ),
                                    };
                                }
                                continue;
                            }
                            BaseAttempt::InitRetry => {
                                self.base_status = status;
                                self.phase = RuntimeInitPhase::SendAuthCheck { attempt: AuthAttempt::InitRetry };
                                continue;
                            }
                        }
                    }
                    PendingEnginePoll::Timeout => {
                        self.result.errors.push("BaseCheck timeout".to_string());
                        let status = CriticalInitStatus::TimedOut;
                        match attempt {
                            BaseAttempt::First => {
                                self.base_status = status;
                                if self.waiting_update {
                                    self.phase = RuntimeInitPhase::BaseUpdateRetryPause {
                                        next_retry: 1,
                                        next_at: Instant::now()
                                            + Duration::from_millis(
                                                DELPHI_BASE_CHECK_UPDATE_RETRY_PAUSE_MS,
                                            ),
                                    };
                                } else {
                                    self.auth_status = CriticalInitStatus::Skipped;
                                    self.phase = RuntimeInitPhase::InitAuthRetryPause {
                                        next_at: Instant::now()
                                            + Duration::from_millis(
                                                DELPHI_INIT_AUTH_RETRY_PAUSE_MS,
                                            ),
                                    };
                                }
                                continue;
                            }
                            BaseAttempt::UpdateRetry { retry_no } => {
                                self.base_status = status;
                                if retry_no < DELPHI_BASE_CHECK_UPDATE_RETRIES as u8 {
                                    self.phase = RuntimeInitPhase::BaseUpdateRetryPause {
                                        next_retry: retry_no + 1,
                                        next_at: Instant::now()
                                            + Duration::from_millis(
                                                DELPHI_BASE_CHECK_UPDATE_RETRY_PAUSE_MS,
                                            ),
                                    };
                                } else {
                                    self.auth_status = CriticalInitStatus::Skipped;
                                    self.phase = RuntimeInitPhase::InitAuthRetryPause {
                                        next_at: Instant::now()
                                            + Duration::from_millis(
                                                DELPHI_INIT_AUTH_RETRY_PAUSE_MS,
                                            ),
                                    };
                                }
                                continue;
                            }
                            BaseAttempt::InitRetry => {
                                self.base_status = status;
                                self.phase = RuntimeInitPhase::Done;
                                return RuntimeInitPoll::Failed(ConnectError::from(InitError::CriticalStepTimedOut("BaseCheck")));
                            }
                        }
                    }
                    PendingEnginePoll::Disconnected => {
                        self.phase = RuntimeInitPhase::Done;
                        return RuntimeInitPoll::Failed(ConnectError::from(
                            InitError::SendChannelClosed,
                        ));
                    }
                },
                RuntimeInitPhase::BaseUpdateRetryPause {
                    next_retry,
                    next_at,
                } => {
                    if Instant::now() >= next_at {
                        self.phase = RuntimeInitPhase::SendBaseCheck {
                            attempt: BaseAttempt::UpdateRetry {
                                retry_no: next_retry,
                            },
                        };
                        continue;
                    }
                    self.phase = RuntimeInitPhase::BaseUpdateRetryPause {
                        next_retry,
                        next_at,
                    };
                    return RuntimeInitPoll::Pending { changed };
                }
                RuntimeInitPhase::SendAuthCheck { attempt } => {
                    self.record_attempt(InitStep::AuthCheck);
                    let pending = begin_engine_init_step(
                        client,
                        crate::commands::engine_request::auth_check(),
                        self.timeouts.base_auth,
                    );
                    self.phase = RuntimeInitPhase::WaitAuthCheck { attempt, pending };
                    continue;
                }
                RuntimeInitPhase::WaitAuthCheck {
                    attempt,
                    mut pending,
                } => {
                    let status = match poll_engine_init_step(client, &mut pending) {
                        PendingEnginePoll::Pending => {
                            self.phase = RuntimeInitPhase::WaitAuthCheck { attempt, pending };
                            return RuntimeInitPoll::Pending { changed };
                        }
                        PendingEnginePoll::Response(resp) => {
                            self.apply_auth_check_response(client, resp)
                        }
                        PendingEnginePoll::Timeout => {
                            self.result.errors.push("AuthCheck timeout".to_string());
                            CriticalInitStatus::TimedOut
                        }
                        PendingEnginePoll::Disconnected => {
                            self.phase = RuntimeInitPhase::Done;
                            return RuntimeInitPoll::Failed(ConnectError::from(
                                InitError::SendChannelClosed,
                            ));
                        }
                    };
                    if status.is_ok() {
                        self.mark_completed(InitStep::AuthCheck);
                        fire_init_step(client, "AuthCheck", self.init_started_at);
                    }
                    match attempt {
                        AuthAttempt::First => {
                            self.auth_status = status;
                            if !self.base_status.is_ok() || !self.auth_status.is_ok() {
                                self.phase = RuntimeInitPhase::InitAuthRetryPause {
                                    next_at: Instant::now()
                                        + Duration::from_millis(DELPHI_INIT_AUTH_RETRY_PAUSE_MS),
                                };
                            } else {
                                self.phase = RuntimeInitPhase::SendGetMarketsList;
                            }
                            continue;
                        }
                        AuthAttempt::InitRetry => {
                            self.auth_status = status;
                            if self.auth_status.is_ok() {
                                self.result.errors.truncate(self.auth_block_errors_before);
                                if self.strategy_schema.is_none() {
                                    self.ensure_strategy_schema_started(client, dispatcher);
                                }
                                self.phase = RuntimeInitPhase::SendGetMarketsList;
                                continue;
                            }
                            self.phase = RuntimeInitPhase::Done;
                            return RuntimeInitPoll::Failed(ConnectError::from(
                                self.auth_status
                                    .final_error("AuthCheck")
                                    .unwrap_or(InitError::CriticalStepTimedOut("AuthCheck")),
                            ));
                        }
                    }
                }
                RuntimeInitPhase::InitAuthRetryPause { next_at } => {
                    if Instant::now() >= next_at {
                        self.phase = RuntimeInitPhase::SendBaseCheck {
                            attempt: BaseAttempt::InitRetry,
                        };
                        continue;
                    }
                    self.phase = RuntimeInitPhase::InitAuthRetryPause { next_at };
                    return RuntimeInitPoll::Pending { changed };
                }
                RuntimeInitPhase::SendGetMarketsList => {
                    if !client.is_authorized() {
                        self.phase = RuntimeInitPhase::SendGetMarketsList;
                        return RuntimeInitPoll::Pending { changed };
                    }
                    if self.strategy_schema.is_none() {
                        self.ensure_strategy_schema_started(client, dispatcher);
                    }
                    self.record_attempt(InitStep::GetMarketsList);
                    let pending = begin_engine_init_step(
                        client,
                        crate::commands::engine_request::get_markets_list(),
                        self.timeouts.get_markets_list,
                    );
                    self.phase = RuntimeInitPhase::WaitGetMarketsList { pending };
                    continue;
                }
                RuntimeInitPhase::WaitGetMarketsList { mut pending } => {
                    let resp = match self.poll_required_engine_response(
                        client,
                        &mut pending,
                        "GetMarketsList",
                    ) {
                        Ok(RequiredEngineResponsePoll::Response(resp)) => resp,
                        Ok(RequiredEngineResponsePoll::Pending) => {
                            self.phase = RuntimeInitPhase::WaitGetMarketsList { pending };
                            return RuntimeInitPoll::Pending { changed };
                        }
                        Ok(RequiredEngineResponsePoll::Timeout) => {
                            warn!(target: "moonproto::init",
                                "GetMarketsList did not complete within {:?}; retrying the current init step",
                                self.timeouts.get_markets_list);
                            self.phase = RuntimeInitPhase::SendGetMarketsList;
                            return RuntimeInitPoll::Pending { changed };
                        }
                        Err(err) => {
                            self.phase = RuntimeInitPhase::Done;
                            return RuntimeInitPoll::Failed(ConnectError::from(err));
                        }
                    };
                    if let Err(err) = apply_required_get_markets_list_response(
                        dispatcher,
                        &resp,
                        &mut self.result,
                    ) {
                        self.phase = RuntimeInitPhase::Done;
                        return RuntimeInitPoll::Failed(ConnectError::from(err));
                    }
                    self.result.markets_response_bytes = resp.data.len();
                    self.mark_completed(InitStep::GetMarketsList);
                    fire_init_step(client, "GetMarketsList", self.init_started_at);
                    client.reconnect.tracked_indexes_peer_app_token = client.peer_app_token;
                    self.phase = RuntimeInitPhase::SendUpdateMarketsList;
                    changed = true;
                    continue;
                }
                RuntimeInitPhase::SendUpdateMarketsList => {
                    if !client.is_authorized() {
                        self.phase = RuntimeInitPhase::SendUpdateMarketsList;
                        return RuntimeInitPoll::Pending { changed };
                    }
                    self.record_attempt(InitStep::UpdateMarketsList);
                    let pending = begin_engine_init_step(
                        client,
                        crate::commands::engine_request::update_markets_list(),
                        self.timeouts.update_markets_list,
                    );
                    self.phase = RuntimeInitPhase::WaitUpdateMarketsList { pending };
                    continue;
                }
                RuntimeInitPhase::WaitUpdateMarketsList { mut pending } => {
                    let resp = match self.poll_required_engine_response(
                        client,
                        &mut pending,
                        "UpdateMarketsList",
                    ) {
                        Ok(RequiredEngineResponsePoll::Response(resp)) => resp,
                        Ok(RequiredEngineResponsePoll::Pending) => {
                            self.phase = RuntimeInitPhase::WaitUpdateMarketsList { pending };
                            return RuntimeInitPoll::Pending { changed };
                        }
                        Ok(RequiredEngineResponsePoll::Timeout) => {
                            warn!(target: "moonproto::init",
                                "UpdateMarketsList did not complete within {:?}; retrying the current init step",
                                self.timeouts.update_markets_list);
                            self.phase = RuntimeInitPhase::SendUpdateMarketsList;
                            return RuntimeInitPoll::Pending { changed };
                        }
                        Err(err) => {
                            self.phase = RuntimeInitPhase::Done;
                            return RuntimeInitPoll::Failed(ConnectError::from(err));
                        }
                    };
                    if let Err(err) = apply_required_update_markets_list_response(
                        dispatcher,
                        &resp,
                        &mut self.result,
                    ) {
                        self.phase = RuntimeInitPhase::Done;
                        return RuntimeInitPoll::Failed(ConnectError::from(err));
                    }
                    self.result.update_markets_response_bytes = resp.data.len();
                    self.mark_completed(InitStep::UpdateMarketsList);
                    fire_init_step(client, "UpdateMarketsList", self.init_started_at);
                    client.subscriptions.domain_restore = DomainRestoreIntent {
                        fetch_indexes: true,
                    };
                    self.phase = RuntimeInitPhase::WaitStrategySchema;
                    changed = true;
                    continue;
                }
                RuntimeInitPhase::WaitStrategySchema => {
                    if !client.is_authorized() {
                        self.phase = RuntimeInitPhase::WaitStrategySchema;
                        return RuntimeInitPoll::Pending { changed };
                    }
                    let timeout = self.timeouts.strategy_schema;
                    let Some(pending) = self.strategy_schema.as_mut() else {
                        self.ensure_strategy_schema_started(client, dispatcher);
                        self.phase = RuntimeInitPhase::WaitStrategySchema;
                        continue;
                    };
                    match poll_required_strategy_schema_step(
                        client,
                        dispatcher,
                        &mut self.result,
                        pending,
                        timeout,
                    ) {
                        StrategySchemaPoll::Ready => {
                            self.mark_completed(InitStep::StrategySchema);
                            fire_init_step(client, "StrategySchema", self.init_started_at);
                            self.phase = RuntimeInitPhase::SendStartupState;
                            changed = true;
                            continue;
                        }
                        StrategySchemaPoll::Pending => {
                            self.phase = RuntimeInitPhase::WaitStrategySchema;
                            return RuntimeInitPoll::Pending { changed };
                        }
                        StrategySchemaPoll::Timeout => {
                            warn!(target: "moonproto::init",
                                "strategy schema did not complete within {:?}; retrying the current init step",
                                self.timeouts.strategy_schema);
                            self.strategy_schema = None;
                            self.phase = RuntimeInitPhase::WaitStrategySchema;
                            return RuntimeInitPoll::Pending { changed };
                        }
                        StrategySchemaPoll::Failed(err) => {
                            client.set_domain_ready(false);
                            self.phase = RuntimeInitPhase::Done;
                            return RuntimeInitPoll::Failed(ConnectError::from(err));
                        }
                    }
                }
                RuntimeInitPhase::SendStartupState => {
                    if !self.result.startup_state_supported {
                        self.phase = RuntimeInitPhase::PostInit;
                        continue;
                    }
                    if !client.is_authorized() {
                        self.phase = RuntimeInitPhase::SendStartupState;
                        return RuntimeInitPoll::Pending { changed };
                    }
                    self.record_attempt(InitStep::CoreStartupState);
                    let pending = begin_engine_init_step(
                        client,
                        crate::commands::engine_request::get_startup_state(),
                        self.timeouts.base_auth,
                    );
                    self.phase = RuntimeInitPhase::WaitStartupState { pending };
                    continue;
                }
                RuntimeInitPhase::WaitStartupState { mut pending } => {
                    let response = match self.poll_required_engine_response(client, &mut pending, "CoreStartupState") {
                        Ok(RequiredEngineResponsePoll::Pending) => {
                            self.phase = RuntimeInitPhase::WaitStartupState { pending };
                            return RuntimeInitPoll::Pending { changed };
                        }
                        Ok(RequiredEngineResponsePoll::Timeout) => {
                            self.phase = RuntimeInitPhase::SendStartupState;
                            return RuntimeInitPoll::Pending { changed };
                        }
                        Ok(RequiredEngineResponsePoll::Response(response)) => response,
                        Err(error) => {
                            self.phase = RuntimeInitPhase::Done;
                            return RuntimeInitPoll::Failed(ConnectError::from(error));
                        }
                    };
                    let state = if response.method == crate::commands::engine_api::EngineMethod::GetStartupState {
                        crate::commands::engine_api::parse_startup_state(&response.data)
                    } else {
                        None
                    };
                    let Some(state) = state else {
                        self.phase = RuntimeInitPhase::Done;
                        return RuntimeInitPoll::Failed(ConnectError::from(InitError::CriticalStepFailed {
                            step: "CoreStartupState", message: "incomplete or unsupported initial state snapshot".into(),
                        }));
                    };
                    dispatcher.apply_startup_state(state);
                    self.mark_completed(InitStep::CoreStartupState);
                    fire_init_step(client, "CoreStartupState", self.init_started_at);
                    self.phase = RuntimeInitPhase::PostInit;
                    changed = true;
                    continue;
                }
                RuntimeInitPhase::PostInit => {
                    client.set_domain_ready(true);
                    send_post_init_resync(client, dispatcher, &self.cfg, &mut self.result);
                    client.send_registry_subscriptions_after_init();
                    if let Some(mode) = self.cfg.subscribe_trades {
                        client.subscribe_all_trades(mode.want_market_makers());
                        self.result.trades_subscribed = true;
                    }
                    for name in &self.cfg.subscribe_orderbooks {
                        client.subscribe_orderbook(name);
                        self.result.orderbooks_subscribed += 1;
                    }
                    self.phase = RuntimeInitPhase::PostInitFlush {
                        until: Instant::now() + Duration::from_millis(100),
                    };
                    changed = true;
                    continue;
                }
                RuntimeInitPhase::PostInitFlush { until } => {
                    if Instant::now() >= until {
                        self.mark_completed(InitStep::PostInitFlush);
                        fire_init_step(client, "PostInitFlush", self.init_started_at);
                        self.phase = RuntimeInitPhase::Done;
                        return RuntimeInitPoll::Ready(std::mem::take(&mut self.result));
                    }
                    self.phase = RuntimeInitPhase::PostInitFlush { until };
                    return RuntimeInitPoll::Pending { changed };
                }
                RuntimeInitPhase::Done => {
                    self.phase = RuntimeInitPhase::Done;
                    return RuntimeInitPoll::Pending { changed };
                }
            }
        }
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) fn profile_source(&self) -> (u8, u8) {
        use crate::commands::engine_api::EngineMethod;

        match self.phase {
            RuntimeInitPhase::SendBaseCheck { .. }
            | RuntimeInitPhase::WaitBaseCheck { .. }
            | RuntimeInitPhase::BaseUpdateRetryPause { .. } => {
                (Command::API.to_byte(), EngineMethod::BaseCheck.to_byte())
            }
            RuntimeInitPhase::SendAuthCheck { .. }
            | RuntimeInitPhase::WaitAuthCheck { .. }
            | RuntimeInitPhase::InitAuthRetryPause { .. } => {
                (Command::API.to_byte(), EngineMethod::AuthCheck.to_byte())
            }
            RuntimeInitPhase::SendGetMarketsList | RuntimeInitPhase::WaitGetMarketsList { .. } => (
                Command::API.to_byte(),
                EngineMethod::GetMarketsList.to_byte(),
            ),
            RuntimeInitPhase::SendUpdateMarketsList
            | RuntimeInitPhase::WaitUpdateMarketsList { .. } => (
                Command::API.to_byte(),
                EngineMethod::UpdateMarketsList.to_byte(),
            ),
            RuntimeInitPhase::WaitStrategySchema => (Command::Strat.to_byte(), u8::MAX),
            RuntimeInitPhase::SendStartupState | RuntimeInitPhase::WaitStartupState { .. } => (
                Command::API.to_byte(), EngineMethod::GetStartupState.to_byte(),
            ),
            RuntimeInitPhase::PostInit | RuntimeInitPhase::PostInitFlush { .. } => {
                (Command::Grouped.to_byte(), u8::MAX)
            }
            RuntimeInitPhase::WaitAuthorized
            | RuntimeInitPhase::ServerUpdateAuthWait { .. }
            | RuntimeInitPhase::Done => (u8::MAX, u8::MAX),
        }
    }

    fn ensure_strategy_schema_started(
        &mut self,
        client: &mut Client,
        dispatcher: &crate::events::EventDispatcher,
    ) {
        if self.strategy_schema.is_none() {
            self.record_attempt(InitStep::StrategySchema);
            self.strategy_schema = Some(begin_required_strategy_schema_step(client, dispatcher));
        }
    }

    fn apply_base_check_response(
        &mut self,
        client: &mut Client,
        resp: EngineResponse,
    ) -> CriticalInitStatus {
        if resp.success {
            self.result.base_check_ok = true;
            let (info, capabilities) = crate::commands::engine_api::parse_base_check_with_capabilities(&resp.data);
            self.result.startup_state_supported = capabilities & 1 != 0;
            client.identity.capabilities = capabilities;
            client.set_server_info(info);
            CriticalInitStatus::Ok
        } else {
            let message = response_error_message(&resp);
            self.result
                .errors
                .push(format!("BaseCheck error: {message}"));
            CriticalInitStatus::Failed(message)
        }
    }

    fn apply_auth_check_response(
        &mut self,
        client: &mut Client,
        resp: EngineResponse,
    ) -> CriticalInitStatus {
        if resp.success {
            let len = resp.data.len();
            match parse_auth_check_response(&resp.data) {
                Some(auth) => {
                    client.set_auth_info(auth.clone());
                    self.result.auth_info = Some(auth);
                }
                None => {
                    self.result
                        .errors
                        .push(format!("AuthCheck parse: malformed payload ({len} bytes)"));
                }
            }
            self.result.auth_check_ok = true;
            CriticalInitStatus::Ok
        } else {
            let message = response_error_message(&resp);
            self.result
                .errors
                .push(format!("AuthCheck error: {message}"));
            CriticalInitStatus::Failed(message)
        }
    }

    fn poll_required_engine_response(
        &mut self,
        client: &mut Client,
        pending: &mut PendingEngineInit,
        step: &'static str,
    ) -> Result<RequiredEngineResponsePoll, InitError> {
        match poll_engine_init_step(client, pending) {
            PendingEnginePoll::Pending => Ok(RequiredEngineResponsePoll::Pending),
            PendingEnginePoll::Response(resp) if resp.success => {
                Ok(RequiredEngineResponsePoll::Response(resp))
            }
            PendingEnginePoll::Response(resp) => {
                let message = response_error_message(&resp);
                self.result.errors.push(format!("{step} error: {message}"));
                Err(InitError::CriticalStepFailed { step, message })
            }
            PendingEnginePoll::Timeout => Ok(RequiredEngineResponsePoll::Timeout),
            PendingEnginePoll::Disconnected => Err(InitError::SendChannelClosed),
        }
    }
}

#[cfg(test)]
mod progress_tests {
    use super::*;

    fn test_client() -> Client {
        Client::new(ClientConfig::new("127.0.0.1", 3000, [0; 16], [0; 16]))
    }

    fn startup_response(uid: u64) -> EngineResponse {
        EngineResponse {
            ver: 4, request_uid: uid, method: crate::commands::engine_api::EngineMethod::GetStartupState,
            success: true, error_code: 0, error_msg: String::new(),
            data: crate::commands::engine_api::startup_state_fixture(),
        }
    }

    fn take_startup_uid(client: &mut Client) -> u64 {
        let (sliced, _, _) = client.take_send_queues_for_test();
        let request = sliced.iter().find(|item| item.cmd == Command::API.to_byte() && item.data.get(11) == Some(&36)).unwrap();
        engine_request_uid(&request.data).unwrap()
    }

    #[test]
    fn startup_snapshot_is_required_even_if_all_ordinary_pushes_were_lost() {
        let mut client = test_client();
        client.authorized = true;
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut machine = RuntimeInitMachine::new(ConnectConfig::default(), &mut dispatcher);
        machine.result.startup_state_supported = true;
        machine.phase = RuntimeInitPhase::SendStartupState;
        assert!(matches!(machine.poll(&mut client, &mut dispatcher), RuntimeInitPoll::Pending { .. }));
        assert!(!client.is_domain_ready());
        assert!(dispatcher.settings().profit_state.is_none());
        assert_eq!(machine.current_step(), Some(InitStep::CoreStartupState));
        let uid = take_startup_uid(&mut client);
        assert!(client.pending_api.api_pending.dispatch(startup_response(uid)).is_none());
        assert!(matches!(machine.poll(&mut client, &mut dispatcher), RuntimeInitPoll::Pending { .. }));
        assert!(client.is_domain_ready());
        assert!(machine.completed_steps.contains(InitStep::CoreStartupState));
        assert!(dispatcher.settings().runtime_state.is_some());
        assert!(dispatcher.settings().kernel_license_state.is_some());
        assert_eq!(dispatcher.settings().profit_state.unwrap().rep_total_profit, 123.5);
        assert_eq!(dispatcher.strats().strategies_running(), Some(true));
        assert!(client.pending_api.api_pending.dispatch(startup_response(uid)).is_some(), "duplicate has no active waiter");
    }

    #[test]
    fn lost_snapshot_retries_with_new_uid_and_does_not_repeat_market_initialization() {
        let mut client = test_client();
        client.authorized = true;
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut machine = RuntimeInitMachine::new(ConnectConfig::new(InitConfig {
            step_timeout: Some(Duration::ZERO), ..Default::default()
        }), &mut dispatcher);
        machine.result.startup_state_supported = true;
        machine.mark_completed(InitStep::GetMarketsList);
        machine.mark_completed(InitStep::StrategySchema);
        machine.phase = RuntimeInitPhase::SendStartupState;
        assert!(matches!(machine.poll(&mut client, &mut dispatcher), RuntimeInitPoll::Pending { .. }));
        let old_uid = take_startup_uid(&mut client);
        assert!(!client.is_domain_ready());
        machine.timeouts.base_auth = Duration::from_secs(5);
        assert!(matches!(machine.poll(&mut client, &mut dispatcher), RuntimeInitPoll::Pending { .. }));
        let new_uid = take_startup_uid(&mut client);
        assert_ne!(new_uid, old_uid);
        assert!(client.pending_api.api_pending.dispatch(startup_response(old_uid)).is_some());
        assert!(!client.is_domain_ready());
        assert!(client.pending_api.api_pending.dispatch(startup_response(new_uid)).is_none());
        assert!(matches!(machine.poll(&mut client, &mut dispatcher), RuntimeInitPoll::Pending { .. }));
        assert!(client.is_domain_ready());
        assert_eq!(machine.retry_counts[InitStep::CoreStartupState as usize], 1);
        assert!(machine.completed_steps.contains(InitStep::GetMarketsList));
        assert!(machine.completed_steps.contains(InitStep::StrategySchema));
    }

    #[test]
    fn malformed_snapshot_fails_without_publishing_partial_state() {
        let mut client = test_client();
        client.authorized = true;
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut machine = RuntimeInitMachine::new(ConnectConfig::default(), &mut dispatcher);
        machine.result.startup_state_supported = true;
        machine.phase = RuntimeInitPhase::SendStartupState;
        machine.poll(&mut client, &mut dispatcher);
        let uid = take_startup_uid(&mut client);
        let mut response = startup_response(uid);
        response.data.pop();
        assert!(client.pending_api.api_pending.dispatch(response).is_none());
        assert!(matches!(machine.poll(&mut client, &mut dispatcher), RuntimeInitPoll::Failed(_)));
        assert!(!client.is_domain_ready());
        assert!(dispatcher.settings().runtime_state.is_none());
        assert!(dispatcher.settings().profit_state.is_none());
    }

    #[test]
    fn legacy_core_does_not_receive_an_unsupported_startup_request() {
        let mut client = test_client();
        client.authorized = true;
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut machine = RuntimeInitMachine::new(ConnectConfig::default(), &mut dispatcher);
        machine.apply_base_check_response(&mut client, EngineResponse {
            method: crate::commands::engine_api::EngineMethod::BaseCheck,
            data: Vec::new(), ..startup_response(1)
        });
        machine.phase = RuntimeInitPhase::SendStartupState;
        machine.poll(&mut client, &mut dispatcher);
        assert!(client.is_domain_ready());
        assert!(!machine.completed_steps.contains(InitStep::CoreStartupState));
        let (sliced, _, _) = client.take_send_queues_for_test();
        assert!(sliced.iter().all(|item| item.cmd != Command::API.to_byte() || item.data.get(11) != Some(&36)));
    }

    #[test]
    fn base_check_sends_log_preference_and_post_init_reapplies_it() {
        assert!(InitConfig::default().subscribe_logs);
        for subscribe in [true, false] {
            let mut client = test_client();
            client.authorized = true;
            let mut dispatcher = crate::events::EventDispatcher::new();
            let cfg = InitConfig { subscribe_logs: subscribe, ..InitConfig::default() };
            let mut machine = RuntimeInitMachine::new(ConnectConfig::new(cfg.clone()), &mut dispatcher);
            assert!(matches!(machine.poll(&mut client, &mut dispatcher), RuntimeInitPoll::Pending { .. }));
            let (sliced, high, low) = client.take_send_queues_for_test();
            assert!(high.is_empty() && low.is_empty());
            assert_eq!(sliced.len(), 1);
            // Empty market name/list, ParamsSize=5, u32 presence mask=1, bool.
            assert_eq!(
                &sliced[0].data[11..],
                &[1, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 1, 0, 0, 0, u8::from(subscribe)],
            );
            assert_eq!(client.subscriptions.subscription_registry.lock().logs_sub, Some(subscribe));

            // Fine before domain_ready does not replay subscriptions. The
            // final Init resync must still configure this replacement session.
            client.server_token = 2;
            client.set_domain_ready(true);
            send_post_init_resync(&mut client, &mut dispatcher, &cfg, &mut InitResult::default());
            let (_, high, _) = client.take_send_queues_for_test();
            let logs: Vec<_> = high.iter()
                .filter(|item| item.cmd == Command::UI.to_byte() && item.data[0] == 49)
                .collect();
            assert_eq!(logs.len(), 1);
            assert_eq!(&logs[0].data[11..], &[u8::from(subscribe), 1]);
        }
    }

    #[test]
    fn default_timeouts_match_each_init_payload_class() {
        let mut dispatcher = crate::events::EventDispatcher::new();
        let defaults = RuntimeInitMachine::new(ConnectConfig::default(), &mut dispatcher);

        assert_eq!(
            defaults.timeouts,
            InitTimeouts {
                base_auth: Duration::from_millis(
                    crate::api_pending::DEFAULT_PENDING_TIMEOUT_MS as u64,
                ),
                get_markets_list: Duration::from_millis(DEFAULT_GET_MARKETS_LIST_INIT_TIMEOUT_MS,),
                update_markets_list: Duration::from_millis(
                    DEFAULT_UPDATE_MARKETS_LIST_INIT_TIMEOUT_MS,
                ),
                strategy_schema: Duration::from_millis(DEFAULT_STRATEGY_SCHEMA_INIT_TIMEOUT_MS,),
            }
        );

        let override_timeout = Duration::from_secs(7);
        let overridden = RuntimeInitMachine::new(
            ConnectConfig::new(InitConfig {
                step_timeout: Some(override_timeout),
                ..InitConfig::default()
            }),
            &mut dispatcher,
        );
        assert_eq!(
            overridden.timeouts,
            InitTimeouts {
                base_auth: override_timeout,
                get_markets_list: override_timeout,
                update_markets_list: override_timeout,
                strategy_schema: override_timeout,
            }
        );
    }

    #[test]
    fn required_market_timeout_retries_only_the_current_step() {
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut machine = RuntimeInitMachine::new(
            ConnectConfig::new(InitConfig {
                step_timeout: Some(Duration::ZERO),
                ..InitConfig::default()
            }),
            &mut dispatcher,
        );
        let mut client = test_client();
        client.authorized = true;
        machine.result.base_check_ok = true;
        machine.record_attempt(InitStep::GetMarketsList);
        machine.phase = RuntimeInitPhase::WaitGetMarketsList {
            pending: begin_engine_init_step(
                &client,
                crate::commands::engine_request::get_markets_list(),
                Duration::ZERO,
            ),
        };

        assert!(matches!(
            machine.poll(&mut client, &mut dispatcher),
            RuntimeInitPoll::Pending { .. }
        ));
        assert!(matches!(
            machine.phase,
            RuntimeInitPhase::SendGetMarketsList
        ));
        assert_eq!(machine.startup_status().current_step_retries, 0);
        assert!(matches!(
            machine.poll(&mut client, &mut dispatcher),
            RuntimeInitPoll::Pending { .. }
        ));
        assert!(machine.result.base_check_ok);
        assert_eq!(
            machine.startup_status(),
            RuntimeInitStatus {
                current_step: Some(InitStep::GetMarketsList),
                completed_steps: InitStepSet::default(),
                current_step_retries: 1,
                total_retries: 1,
            }
        );
    }

    #[test]
    fn disconnected_transport_waits_for_reauthorization_before_retrying() {
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut machine = RuntimeInitMachine::new(ConnectConfig::default(), &mut dispatcher);
        let mut client = test_client();
        client.authorized = false;
        machine.phase = RuntimeInitPhase::SendGetMarketsList;

        assert!(matches!(
            machine.poll(&mut client, &mut dispatcher),
            RuntimeInitPoll::Pending { .. }
        ));
        assert!(matches!(
            machine.phase,
            RuntimeInitPhase::SendGetMarketsList
        ));
        assert_eq!(machine.startup_status().current_step_retries, 0);
        assert_eq!(machine.startup_status().total_retries, 0);
    }

    #[test]
    fn domain_gate_stays_closed_until_post_init() {
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut machine = RuntimeInitMachine::new(ConnectConfig::default(), &mut dispatcher);
        let mut client = test_client();
        client.authorized = true;
        machine.strategy_schema = Some(begin_required_strategy_schema_step(
            &mut client,
            &dispatcher,
        ));
        machine.phase = RuntimeInitPhase::WaitStrategySchema;

        assert!(matches!(
            machine.poll(&mut client, &mut dispatcher),
            RuntimeInitPoll::Pending { .. }
        ));
        assert!(!client.is_domain_ready());

        machine.mark_completed(InitStep::StrategySchema);
        machine.phase = RuntimeInitPhase::PostInit;
        assert!(matches!(
            machine.poll(&mut client, &mut dispatcher),
            RuntimeInitPoll::Pending { .. }
        ));
        assert!(client.is_domain_ready());
    }

    #[test]
    fn retry_count_starts_only_after_a_step_was_actually_sent_once() {
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut machine = RuntimeInitMachine::new(ConnectConfig::default(), &mut dispatcher);
        machine.phase = RuntimeInitPhase::SendAuthCheck {
            attempt: AuthAttempt::InitRetry,
        };

        machine.record_attempt(InitStep::AuthCheck);
        assert_eq!(machine.startup_status().current_step_retries, 0);
        assert_eq!(machine.startup_status().total_retries, 0);

        machine.record_attempt(InitStep::AuthCheck);
        assert_eq!(machine.startup_status().current_step_retries, 1);
        assert_eq!(machine.startup_status().total_retries, 1);
    }

    #[test]
    fn startup_status_tracks_completed_steps_without_strings() {
        let mut dispatcher = crate::events::EventDispatcher::new();
        let mut machine = RuntimeInitMachine::new(ConnectConfig::default(), &mut dispatcher);
        machine.mark_completed(InitStep::BaseCheck);
        machine.mark_completed(InitStep::AuthCheck);
        machine.phase = RuntimeInitPhase::SendGetMarketsList;

        let status = machine.startup_status();
        assert_eq!(status.current_step, Some(InitStep::GetMarketsList));
        assert!(status.completed_steps.contains(InitStep::BaseCheck));
        assert!(status.completed_steps.contains(InitStep::AuthCheck));
        assert!(!status.completed_steps.contains(InitStep::GetMarketsList));
        assert_eq!(
            status.completed_steps.iter().collect::<Vec<_>>(),
            vec![InitStep::BaseCheck, InitStep::AuthCheck]
        );
    }
}
