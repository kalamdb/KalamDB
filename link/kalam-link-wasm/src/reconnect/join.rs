//! Browser transport for the shared Link JOIN session. Only the root is
//! a public subscription. Child IDs route frames onto that same callback.
use link_common::{
    models::{ClientMessage, ServerMessage},
    subscription::{InnerJoinAck, JoinSession, JoinStep, LiveRowsEvent},
};
use wasm_bindgen::JsValue;
use web_sys::WebSocket;

use super::BrowserConnection;

impl BrowserConnection {
    pub(crate) fn send_registration(
        &self,
        socket: &WebSocket,
        message: ClientMessage,
    ) -> Result<(), JsValue> {
        if let ClientMessage::Subscribe { subscription } = &message {
            let allowed = self
                .subscriptions
                .borrow()
                .get(&subscription.id)
                .is_some_and(|state| state.supports_join());
            if allowed {
                return self
                    .send_control(socket, JoinSession::frame(message, None).map_err(js_error)?);
            }
        }
        self.send(socket, &message)
    }

    fn send_control(&self, socket: &WebSocket, frame: String) -> Result<(), JsValue> {
        socket.send_with_str(&frame)?;
        let trace = self.on_send.borrow().clone();
        if let Some(trace) = trace {
            let _ = trace.call1(&JsValue::NULL, &JsValue::from_str(&frame));
        }
        Ok(())
    }

    pub(super) fn register_join(
        &self,
        socket: &WebSocket,
        ack: InnerJoinAck,
    ) -> Result<(), JsValue> {
        let join = JoinSession::new(ack.inner_join_v1).map_err(js_error)?;
        let root = &join.ids()[0];
        let mut states = self.subscriptions.borrow_mut();
        if join.ids().iter().skip(1).any(|id| states.contains_key(id))
            || join.ids().iter().any(|id| self.join_routes.borrow().contains_key(id))
        {
            return Err("Duplicate JOIN route".into());
        }
        let Some(state) = states.get_mut(root) else {
            // The caller cancelled while the plan was on the wire.
            drop(states);
            for id in join.ids() {
                self.unsubscribe_route(socket, id)?;
            }
            return Ok(());
        };
        if !state.supports_join() {
            return Err("Unexpected JOIN plan".into());
        }
        self.index_join(root, &join);
        state.awaiting_join_plan = false;
        state.join = Some(Box::new(join));
        state.awaiting_initial_response = false;
        state.pending_subscribe_reject = None;
        let resolve = state.pending_subscribe_resolve.take();
        drop(states);
        if let Some(resolve) = resolve {
            let _ = resolve.call0(&JsValue::NULL);
        }
        Ok(())
    }

    fn index_join(&self, root: &str, join: &JoinSession) {
        let mut routes = self.join_routes.borrow_mut();
        routes.retain(|_, owner| owner != root);
        for id in join
            .ids()
            .iter()
            .map(String::as_str)
            .chain(join.previous_id())
            .chain(join.snapshot_id())
        {
            routes.insert(id.to_owned(), root.to_owned());
        }
    }

    pub(crate) fn close_join(&self, root: &str, join: &JoinSession) -> Result<(), JsValue> {
        self.join_routes.borrow_mut().retain(|_, owner| owner != root);
        if let Some(socket) = self.socket() {
            for id in join.ids().iter().map(String::as_str).chain(join.snapshot_id()) {
                self.unsubscribe_route(&socket, id)?;
            }
        }
        Ok(())
    }

    fn unsubscribe_route(&self, socket: &WebSocket, id: &str) -> Result<(), JsValue> {
        self.send(
            socket,
            &ClientMessage::Unsubscribe {
                subscription_id: id.to_owned(),
            },
        )
    }

    pub(super) fn dispatch_join(
        &self,
        socket: &WebSocket,
        event: ServerMessage,
    ) -> Result<Option<ServerMessage>, JsValue> {
        let root = event
            .subscription_id()
            .and_then(|id| self.join_routes.borrow().get(id).cloned());
        let Some(root) = root else {
            if event.subscription_id().is_some_and(|id| {
                self.subscriptions
                    .borrow()
                    .get(id)
                    .is_some_and(|state| state.awaiting_join_plan)
            }) && JoinSession::stale_before_plan(&event)
            {
                return Ok(None);
            }
            return Ok(Some(event));
        };
        let mut states = self.subscriptions.borrow_mut();
        let Some(state) = states.get_mut(&root) else {
            return Ok(None);
        };
        let Some(mut join) = state.join.take() else {
            return Ok(None);
        };
        let finishing = join
            .snapshot_id()
            .filter(|id| Some(*id) == event.subscription_id())
            .map(str::to_owned);
        let step = join.receive(event, None);
        let retired = finishing.filter(|_| join.snapshot_id().is_none());
        if retired.is_some() {
            self.index_join(&root, &join);
        }
        // Never hold a RefCell borrow across a callback or a traced send.
        match step {
            Ok(JoinStep::Recover) => {
                state.awaiting_join_plan = true;
                let request = state.request(&root);
                drop(states);
                self.close_join(&root, &join)?;
                self.send_registration(
                    socket,
                    ClientMessage::Subscribe {
                        subscription: request,
                    },
                )?;
            },
            Err(error) => {
                let callback = state.callback.clone();
                states.remove(&root);
                drop(states);
                self.close_join(&root, &join)?;
                let payload = LiveRowsEvent::Error {
                    subscription_id: root,
                    code: "JOIN_ERROR".into(),
                    message: error.to_string(),
                };
                let _ = callback.call1(
                    &JsValue::NULL,
                    &serde_json::to_string(&payload).map_err(js_error)?.into(),
                );
            },
            Ok(JoinStep::NextPage(id, cursor)) => {
                state.join = Some(join);
                drop(states);
                self.send(
                    socket,
                    &ClientMessage::NextBatch {
                        subscription_id: id,
                        last_seq_id: Some(cursor),
                    },
                )?;
            },
            Ok(JoinStep::Ready) => {
                state.resume_pending = false;
                let payload = serde_json::to_string(&join.snapshot()).map_err(js_error)?;
                let callback = state.callback.clone();
                state.join = Some(join);
                drop(states);
                if let Some(id) = retired {
                    self.unsubscribe_route(socket, &id)?;
                }
                let _ = callback.call1(&JsValue::NULL, &payload.into());
            },
            Ok(JoinStep::Waiting) => {
                let change = join.pending(&state.sql, Some(&state.options));
                if let Some(change) = &change {
                    join.sent(change.ids());
                    self.index_join(&root, &join);
                }
                state.join = Some(join);
                drop(states);
                if let Some(id) = retired {
                    self.unsubscribe_route(socket, &id)?;
                }
                let Some(change) = change else {
                    return Ok(None);
                };
                for (message, lookup) in change.commands() {
                    if lookup.is_some() {
                        self.send_control(
                            socket,
                            JoinSession::frame(message, lookup).map_err(js_error)?,
                        )?;
                    } else {
                        self.send(socket, &message)?;
                    }
                }
            },
        }
        Ok(None)
    }
}

fn js_error(error: impl std::fmt::Display) -> JsValue {
    JsValue::from_str(&error.to_string())
}
