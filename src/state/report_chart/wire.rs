use super::*;
use std::io::{self, Read, Take};

fn bytes<const N: usize>(r: &mut impl Read) -> io::Result<[u8; N]> {
    let mut value = [0; N];
    r.read_exact(&mut value)?;
    Ok(value)
}

fn invalid() -> io::Error { io::ErrorKind::InvalidData.into() }
fn time(r: &mut impl Read) -> io::Result<MoonTime> { Ok(MoonTime::from_unix_millis(i64::from_le_bytes(bytes(r)?))) }
fn price(r: &mut impl Read) -> io::Result<f32> { Ok(f32::from_le_bytes(bytes(r)?)) }
fn native_id(r: &mut impl Read) -> io::Result<Option<i64>> {
    let id = i64::from_le_bytes(bytes(r)?);
    Ok((id != 0).then_some(id))
}

fn rows<R: Read, T>(r: &mut Take<R>, row_size: u64, mut read: impl FnMut(&mut Take<R>) -> io::Result<T>) -> io::Result<Vec<T>> {
    let count = u32::from_le_bytes(bytes(r)?) as usize;
    if count as u64 > r.limit() / row_size { return Err(invalid()); }
    let mut result = Vec::with_capacity(count);
    for _ in 0..count { result.push(read(r)?); }
    Ok(result)
}

fn prices<R: Read>(r: &mut Take<R>) -> io::Result<Vec<ReportChartPrice>> {
    let mut values = rows(r, 12, |r| Ok(ReportChartPrice { time: time(r)?, price: price(r)? }))?;
    values.sort_by_key(|p| p.time);
    Ok(values)
}

fn lines<R: Read>(r: &mut Take<R>) -> io::Result<ReportChartOrderLines> {
    let segments = rows(r, 34, |r| {
        let native_order_id = native_id(r)?;
        let order_type = OrderType::from_byte(bytes::<1>(r)?[0]);
        let flags = bytes::<1>(r)?[0];
        let create_time = time(r)?;
        let closed = i64::from_le_bytes(bytes(r)?);
        Ok(ReportChartOrder {
            native_order_id, order_type, is_closed: flags & 1 != 0, canceled: flags & 2 != 0,
            is_short: flags & 4 != 0, own_leg: flags & 8 != 0,
            emulator: (flags & 32 != 0).then_some(flags & 16 != 0), create_time,
            close_time: (closed != 0).then(|| MoonTime::from_unix_millis(closed)),
            mean_price: f64::from_le_bytes(bytes(r)?),
        })
    })?;
    let figures = rows(r, 29, |r| {
        Ok(ReportChartFigure {
            native_order_id: native_id(r)?, order_type: OrderType::from_byte(bytes::<1>(r)?[0]),
            stop_price: f64::from_le_bytes(bytes(r)?), stop_time: time(r)?,
            points: rows(r, 16, |r| Ok(OrderLinePoint { time: time(r)?, price: f64::from_le_bytes(bytes(r)?) }))?,
        })
    })?;
    Ok(ReportChartOrderLines { segments, figures })
}

pub(super) fn parse_chart(reader: impl Read, size: usize, report_uid: i64) -> Result<ReportChart, ReportChartError> {
    let mut r = reader.take(size as u64);
    let mut chart = ReportChart { report_uid, trades: None, order_lines: None, mini_candles: None, prices: None };
    let mut decode = || -> io::Result<u8> {
        if bytes::<1>(&mut r)?[0] != 1 { return Err(invalid()); }
        let status = bytes::<1>(&mut r)?[0];
        if status == 1 && r.limit() == 0 { return Ok(status); }
        if status != 0 { return Err(invalid()); }
        while r.limit() != 0 {
            let tag = bytes::<1>(&mut r)?[0];
            let len = u32::from_le_bytes(bytes(&mut r)?) as u64;
            if len > r.limit() { return Err(invalid()); }
            let mut section = (&mut r).take(len);
            match tag {
                0 if chart.trades.is_none() => chart.trades = Some(rows(&mut section, 16, |r| {
                    Ok(TradeHistoryRow { time: time(r)?, price: price(r)?, qty: price(r)? })
                })?),
                1 if chart.order_lines.is_none() => chart.order_lines = Some(lines(&mut section)?),
                2 if chart.mini_candles.is_none() => {
                    let mut candles = rows(&mut section, 28, |r| Ok(MiniCandle {
                        time: time(r)?, cnt: i32::from_le_bytes(bytes(r)?), min_price: price(r)?, max_price: price(r)?,
                        buy_vol: price(r)?, sell_vol: price(r)?,
                    }))?;
                    candles.sort_by_key(|c| c.time);
                    chart.mini_candles = Some(candles);
                },
                3 if chart.prices.is_none() => chart.prices = Some(ReportChartPrices {
                    last_price: prices(&mut section)?, last_avg_price: prices(&mut section)?, mark_price: prices(&mut section)?,
                }),
                0..=3 => return Err(invalid()),
                _ => { io::copy(&mut section, &mut io::sink())?; },
            }
            if section.limit() != 0 { return Err(invalid()); }
        }
        Ok(status)
    };
    match decode().map_err(|_| ReportChartError::InvalidResponse)? {
        1 => Err(ReportChartError::FileUnavailable),
        _ => Ok(chart),
    }
}
