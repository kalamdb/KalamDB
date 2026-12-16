use crate::models::KalamCellValue;

/// The shared WebSocket frame decoded directly into SDK cells.
pub type ServerMessage = kalamdb_commons::websocket_messages::ServerFrame<KalamCellValue>;
