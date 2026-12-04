use crate::ReportChartSections;
use super::registry::CURRENT_PROTO_CMD_VER;

pub(crate) fn build_request(uid: u64, report_uid: i64, sections: ReportChartSections) -> Vec<u8> {
    let mut data = Vec::with_capacity(23);
    data.push(61);
    data.extend_from_slice(&CURRENT_PROTO_CMD_VER.to_le_bytes());
    data.extend_from_slice(&uid.to_le_bytes());
    data.extend_from_slice(&report_uid.to_le_bytes());
    data.extend_from_slice(&sections.0.to_le_bytes());
    data
}
