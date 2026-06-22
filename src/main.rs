use std::{collections::HashMap, sync::Arc};

use anyhow::Context;
use axum::{
    Router,
    extract::{
        self,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::{Html, IntoResponse},
    routing,
};
use futures_util::{sink::SinkExt, stream::StreamExt};
use tokio::{
    net::TcpListener,
    sync::{Mutex, mpsc, oneshot},
};
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    rooms: Arc<Mutex<HashMap<Uuid, WaitingRoom>>>,
}

struct WaitingRoom(
    mpsc::Sender<Message>,
    oneshot::Sender<mpsc::Sender<Message>>,
);

#[derive(serde::Deserialize)]
struct WsQuery {
    id: String,
    first: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let state = AppState {
        rooms: Arc::new(Mutex::new(HashMap::new())),
    };
    let app = Router::new()
        .route("/ws", routing::get(ws_handler))
        .route(
            "/",
            routing::get(async || Html(include_str!("../client/dist/index.html"))),
        )
        .with_state(state);

    let listener = TcpListener::bind("0.0.0.0:3000").await.unwrap();

    tracing::info!("listening on :3000");

    axum::serve(listener, app)
        .await
        .context("axum server exited with error")
}

async fn ws_handler(
    extract::State(state): extract::State<AppState>,
    ws: WebSocketUpgrade,
    extract::Query(query): extract::Query<WsQuery>,
) -> impl IntoResponse {
    let id = match Uuid::parse_str(&query.id) {
        Ok(v) => v,
        Err(_) => {
            return StatusCode::BAD_REQUEST.into_response();
        }
    };

    ws.on_upgrade(async move |socket| {
        if let Err(e) = handle_socket(socket, id, query.first, state).await {
            println!("{e}");
        }
    })
}

struct WaitingGuard {
    id: Uuid,
    rooms: Arc<Mutex<HashMap<Uuid, WaitingRoom>>>,
}

impl Drop for WaitingGuard {
    fn drop(&mut self) {
        let id = self.id;
        let rooms = self.rooms.clone();

        tokio::spawn(async move {
            rooms.lock().await.remove(&id);
        });
    }
}

async fn handle_socket(
    socket: WebSocket,
    id: Uuid,
    first: bool,
    state: AppState,
) -> anyhow::Result<()> {
    tracing::info!("client connected");
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (local_tx, mut local_rx) = mpsc::channel::<Message>(128);
    let mut rooms = state.rooms.lock().await;
    let remote_tx = if first {
        if rooms.get(&id).is_some() {
            return Ok(());
        } else {
            let (one_tx, one_rx) = oneshot::channel();
            rooms.insert(id, WaitingRoom(local_tx.clone(), one_tx));
            drop(rooms);
            let guard = WaitingGuard {
                id,
                rooms: state.rooms.clone(),
            };
            let remote_tx = one_rx.await?;
            std::mem::forget(guard);
            remote_tx
        }
    } else {
        if let Some(WaitingRoom(remote_tx, local_tx_tx)) = rooms.remove(&id) {
            drop(rooms);
            local_tx_tx
                .send(local_tx)
                .map_err(|_| anyhow::anyhow!("ha"))?;
            remote_tx
        } else {
            return Ok(());
        }
    };

    let writer_task = tokio::spawn(async move {
        while let Some(msg) = local_rx.recv().await {
            ws_tx.send(msg).await?;
        }
        anyhow::Ok(())
    });

    let reader_task = tokio::spawn(async move {
        while let Some(msg) = ws_rx.next().await {
            let msg = msg?;
            match msg {
                Message::Text(_) | Message::Binary(_) => {
                    remote_tx.send(msg).await?;
                }
                Message::Close(_) => {
                    break;
                }
                _ => {}
            }
        }
        anyhow::Ok(())
    });

    tokio::select! {
        _ = writer_task => {}
        _ = reader_task => {}
    }
    Ok(())
}
