use std::sync::Arc;
use tokio::sync::Mutex;

use redis::aio::ConnectionManager;
use redis::Client;
use futures::StreamExt;
use tonic::{Request, Response, Status};
use tracing::{error, info, warn};

mod event {
    tonic::include_proto!("event");
}

use event::{
    event_service_server::{EventService, EventServiceServer},
    Event, PublishRequest, PublishResponse, SubscribeRequest,
};

struct EventServiceImpl {
    redis: Arc<Mutex<ConnectionManager>>,
    redis_client: Arc<Client>,
}

#[tonic::async_trait]
impl EventService for EventServiceImpl {
    async fn publish(
        &self,
        request: Request<PublishRequest>,
    ) -> Result<Response<PublishResponse>, Status> {
        let req = request.into_inner();
        let event = req.event.ok_or_else(|| Status::invalid_argument("event is required"))?;

        info!("Publishing event: id={}, type={}", event.id, event.event_type);

        // Serialize event to JSON for Redis
        let event_json = serde_json::to_string(&event)
            .map_err(|e| Status::internal(format!("Failed to serialize event: {}", e)))?;

        // Publish to Redis channel based on event type
        let channel = format!("events:{}", event.event_type);
        let mut conn = self.redis.lock().await;
        let subscribers: i64 = redis::cmd("PUBLISH")
            .arg(&channel)
            .arg(&event_json)
            .query_async(&mut *conn)
            .await
            .map_err(|e| {
                error!("Redis publish error: {}", e);
                Status::internal(format!("Failed to publish to Redis: {}", e))
            })?;

        // Also publish to wildcard channel for "*" subscribers
        let wildcard_channel = "events:*";
        redis::cmd("PUBLISH")
            .arg(wildcard_channel)
            .arg(&event_json)
            .query_async::<_, i64>(&mut *conn)
            .await
            .map_err(|e| {
                warn!("Failed to publish to wildcard channel: {}", e);
                e
            })
            .ok();

        info!(
            "Event published to channel '{}', {} subscribers notified",
            channel, subscribers
        );

        Ok(Response::new(PublishResponse {
            success: true,
            message: format!("Event published to {} subscribers", subscribers),
        }))
    }

    type SubscribeStream = tokio_stream::wrappers::ReceiverStream<Result<Event, Status>>;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let filter = request.into_inner().filter;

        info!("New subscription request with filter: '{}'", filter);

        let (tx, rx) = tokio::sync::mpsc::channel(128);
        let redis_client = self.redis_client.clone();

        // Spawn task to handle Redis subscription
        tokio::spawn(async move {
            let mut pubsub = redis_client
                .get_async_connection()
                .await
                .map_err(|e| {
                    error!("Failed to create pubsub connection: {}", e);
                    Status::internal(format!("Failed to subscribe to Redis: {}", e))
                })
                .unwrap()
                .into_pubsub();

            // Subscribe based on filter pattern
            if filter == "*" || filter.is_empty() {
                // Subscribe to wildcard channel
                pubsub
                    .psubscribe("events:*")
                    .await
                    .map_err(|e| {
                        error!("Failed to subscribe to wildcard channel: {}", e);
                        Status::internal(format!("Failed to subscribe: {}", e))
                    })
                    .unwrap();
            } else if filter.ends_with(".*") {
                // Pattern like "User.*" - subscribe to prefix
                let prefix = filter.strip_suffix(".*").unwrap();
                let pattern = format!("events:{}:*", prefix);
                pubsub
                    .psubscribe(&pattern)
                    .await
                    .map_err(|e| {
                        error!("Failed to subscribe to pattern '{}': {}", pattern, e);
                        Status::internal(format!("Failed to subscribe: {}", e))
                    })
                    .unwrap();
            } else {
                // Exact match - subscribe to specific channel
                let channel = format!("events:{}", filter);
                pubsub
                    .subscribe(&channel)
                    .await
                    .map_err(|e| {
                        error!("Failed to subscribe to channel '{}': {}", channel, e);
                        Status::internal(format!("Failed to subscribe: {}", e))
                    })
                    .unwrap();
            }

            info!("Subscribed to Redis with filter: '{}'", filter);

            // Forward messages from Redis to gRPC stream
            let mut stream = pubsub.into_on_message();
            loop {
                match stream.next().await {
                    Some(msg) => {
                        let payload: String = match msg.get_payload() {
                            Ok(p) => p,
                            Err(e) => {
                                error!("Failed to get payload: {}", e);
                                continue;
                            }
                        };

                        match serde_json::from_str::<Event>(&payload) {
                            Ok(event) => {
                                if tx.send(Ok(event)).await.is_err() {
                                    warn!("Receiver dropped, stopping subscription");
                                    break;
                                }
                            }
                            Err(e) => {
                                error!("Failed to deserialize event: {}", e);
                                if tx
                                    .send(Err(Status::internal("Failed to deserialize event")))
                                    .await
                                    .is_err()
                                {
                                    break;
                                }
                            }
                        }
                    }
                    None => {
                        warn!("Redis subscription stream ended");
                        break;
                    }
                }
            }
        });

        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(rx)))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    // Get Redis URL from environment
    let redis_url = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    info!("Connecting to Redis at: {}", redis_url);

    // Create Redis connection
    let client = redis::Client::open(redis_url)?;
    let connection_manager = ConnectionManager::new(client.clone()).await?;
    let redis = Arc::new(Mutex::new(connection_manager));
    let redis_client = Arc::new(client);

    // Test connection
    let mut conn = redis.lock().await;
    let _: String = redis::cmd("PING")
        .query_async(&mut *conn)
        .await?;
    drop(conn); // Release the lock
    info!("Redis connection established");

    // Get gRPC server address
    let addr = std::env::var("EVENT_SERVICE_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:50051".to_string())
        .parse()?;

    let service = EventServiceImpl {
        redis,
        redis_client,
    };

    info!("Starting event-service gRPC server on {}", addr);

    tonic::transport::Server::builder()
        .add_service(EventServiceServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}


