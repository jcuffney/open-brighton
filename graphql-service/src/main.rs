use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_graphql::{
    Context, EmptyMutation, Object, Schema, SimpleObject, Subscription,
    ID,
};
use async_graphql_axum::{GraphQLRequest, GraphQLResponse};
use axum::{
    extract::{ws::WebSocketUpgrade, Query, State},
    http::HeaderMap,
    response::{sse::Event as SseEvent, IntoResponse, Sse},
    routing::get,
    Router,
};
use std::convert::Infallible;
use futures::{SinkExt, StreamExt};
use axum::extract::ws::Message;
use tonic::transport::Channel;
use tracing::{error, info};
use uuid::Uuid;

mod event {
    tonic::include_proto!("event");
}

use event::event_service_client::EventServiceClient;
use event::{Event, PublishRequest, SubscribeRequest};

// User type implementing Node interface
#[derive(SimpleObject, Clone)]
struct User {
    id: ID,
}

struct QueryRoot;

#[Object]
impl QueryRoot {
    /// Returns the current user
    async fn whoami(&self, ctx: &Context<'_>) -> async_graphql::Result<User> {
        let event_client = ctx.data::<Arc<EventServiceClient<Channel>>>()?;

        // Create a test user
        let user_id = Uuid::new_v4();
        let user = User {
            id: ID::from(user_id.to_string()),
        };

        // Publish a test event via gRPC
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;

        let test_event = Event {
            id: Uuid::new_v4().to_string(),
            event_type: "User.WhoAmI".to_string(),
            payload: serde_json::json!({
                "user_id": user_id.to_string(),
                "action": "whoami_query"
            })
            .to_string(),
            timestamp,
        };

        let mut client = event_client.as_ref().clone();
        let request = tonic::Request::new(PublishRequest {
            event: Some(test_event),
        });

        match client.publish(request).await {
            Ok(response) => {
                info!(
                    "Published test event: {}",
                    response.into_inner().message
                );
            }
            Err(e) => {
                error!("Failed to publish event: {}", e);
                // Don't fail the query if event publishing fails
            }
        }

        Ok(user)
    }

    /// Relay Node interface query
    async fn node(&self, _ctx: &Context<'_>, id: ID) -> async_graphql::Result<Option<User>> {
        // For now, we only support User nodes
        // In a real implementation, you'd decode the ID to determine the type
        // and fetch the appropriate entity
        Ok(Some(User { id }))
    }
}

#[derive(SimpleObject)]
struct EventPayload {
    id: String,
    event_type: String,
    payload: String,
    timestamp: i64,
}

#[derive(Default)]
struct SubscriptionRoot;

#[Subscription]
impl SubscriptionRoot {
    /// Subscribe to events from event-service
    async fn events(
        &self,
        ctx: &Context<'_>,
        filter: Option<String>,
    ) -> async_graphql::Result<impl futures::Stream<Item = EventPayload>> {
        let event_client = ctx.data::<Arc<EventServiceClient<Channel>>>()?;
        let filter = filter.unwrap_or_else(|| "*".to_string());

        info!("GraphQL subscription requested with filter: '{}'", filter);

        let mut client = event_client.as_ref().clone();
        let request = tonic::Request::new(SubscribeRequest { filter });

        let stream = client
            .subscribe(request)
            .await
            .map_err(|e| {
                error!("Failed to subscribe to events: {}", e);
                async_graphql::Error::new(format!("Failed to subscribe to events: {}", e))
            })?
            .into_inner();

        let mapped_stream = stream.filter_map(|result| {
            futures::future::ready(match result {
                Ok(event) => Some(EventPayload {
                    id: event.id,
                    event_type: event.event_type,
                    payload: event.payload,
                    timestamp: event.timestamp,
                }),
                Err(e) => {
                    error!("Error receiving event: {}", e);
                    None
                }
            })
        });

        Ok(mapped_stream)
    }
}

type AppSchema = Arc<Schema<QueryRoot, EmptyMutation, SubscriptionRoot>>;

async fn graphql_handler(
    State(schema): State<AppSchema>,
    _headers: HeaderMap,
    req: GraphQLRequest,
) -> GraphQLResponse {
    schema.execute(req.into_inner()).await.into()
}

async fn graphql_playground() -> impl IntoResponse {
    // Custom GraphiQL that properly supports graphql-ws protocol
    let html = r#"
<!DOCTYPE html>
<html>
<head>
    <title>GraphiQL</title>
    <style>
        body { margin: 0; height: 100vh; }
        #graphiql { height: 100vh; }
    </style>
    <link rel="stylesheet" href="https://unpkg.com/graphiql@3/graphiql.min.css" />
</head>
<body>
    <div id="graphiql"></div>
    <script src="https://unpkg.com/react@18/umd/react.production.min.js"></script>
    <script src="https://unpkg.com/react-dom@18/umd/react-dom.production.min.js"></script>
    <script src="https://unpkg.com/graphiql@3/graphiql.min.js"></script>
    <script src="https://unpkg.com/graphql-ws@5/umd/graphql-ws.min.js"></script>
    <script>
        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = protocol + '//' + window.location.host + '/graphql';
        const httpUrl = window.location.protocol + '//' + window.location.host + '/graphql';
        
        // Create graphql-ws client
        const wsClient = graphqlWs.createClient({
            url: wsUrl,
            connectionParams: {},
        });
        
        // Create custom fetcher
        function createFetcher(url, wsClient) {
            return async function fetcher(graphQLParams, opts) {
                const isSubscription = graphQLParams.query.trim().startsWith('subscription');
                
                if (isSubscription && wsClient) {
                    // Create an async iterable that streams subscription data
                    return {
                        [Symbol.asyncIterator]: async function* () {
                            let unsubscribe;
                            const messageQueue = [];
                            let resolveNext = null;
                            let isDone = false;
                            let error = null;
                            
                            try {
                                unsubscribe = wsClient.subscribe(
                                    {
                                        query: graphQLParams.query,
                                        variables: graphQLParams.variables,
                                        operationName: graphQLParams.operationName,
                                    },
                                    {
                                        next: (data) => {
                                            if (resolveNext) {
                                                resolveNext({ value: data, done: false });
                                                resolveNext = null;
                                            } else {
                                                messageQueue.push(data);
                                            }
                                        },
                                        error: (err) => {
                                            error = err;
                                            isDone = true;
                                            if (resolveNext) {
                                                resolveNext({ done: true });
                                                resolveNext = null;
                                            }
                                        },
                                        complete: () => {
                                            isDone = true;
                                            if (resolveNext) {
                                                resolveNext({ done: true });
                                                resolveNext = null;
                                            }
                                        },
                                    }
                                );
                                
                                // Yield values as they come in
                                while (!isDone || messageQueue.length > 0) {
                                    if (messageQueue.length > 0) {
                                        yield messageQueue.shift();
                                    } else if (!isDone) {
                                        // Wait for next message
                                        const result = await new Promise((resolve) => {
                                            resolveNext = resolve;
                                        });
                                        if (result.done) {
                                            break;
                                        }
                                        yield result.value;
                                    } else {
                                        break;
                                    }
                                }
                                
                                if (error) {
                                    throw error;
                                }
                            } catch (err) {
                                throw err;
                            } finally {
                                if (unsubscribe) {
                                    unsubscribe();
                                }
                            }
                        }
                    };
                } else {
                    const response = await fetch(url, {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(graphQLParams),
                    });
                    return response.json();
                }
            };
        }
        
        const fetcher = createFetcher(httpUrl, wsClient);
        
        ReactDOM.render(
            React.createElement(GraphiQL, { fetcher }),
            document.getElementById('graphiql')
        );
    </script>
</body>
</html>
    "#;
    axum::response::Html(html.to_string())
}

async fn graphql_ws_handler(
    ws: WebSocketUpgrade,
    State(schema): State<AppSchema>,
) -> impl IntoResponse {
    // Accept the WebSocket with graphql-ws subprotocol if requested
    ws.protocols(["graphql-ws", "graphql-transport-ws"])
        .on_upgrade(move |socket| {
        let schema = schema.clone();
        async move {
            let (mut sender, mut receiver) = socket.split();
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Message>();

            // Spawn task to forward messages from channel to WebSocket
            let sender_task = tokio::spawn(async move {
                while let Some(msg) = rx.recv().await {
                    if sender.send(msg).await.is_err() {
                        break;
                    }
                }
            });

            // Handle incoming WebSocket messages
            while let Some(msg) = receiver.next().await {
                match msg {
                    Ok(Message::Text(text)) => {
                                if let Ok(request) = serde_json::from_str::<serde_json::Value>(&text) {
                                    // Handle graphql-ws connection_init
                                    if request.get("type") == Some(&serde_json::json!("connection_init")) {
                                        let _ = tx.send(Message::Text(
                                            serde_json::json!({"type": "connection_ack"}).to_string(),
                                        ));
                                        continue;
                                    }
                                    
                                    // Handle subscriptions-transport-ws init
                                    if request.get("type") == Some(&serde_json::json!("init")) {
                                        let _ = tx.send(Message::Text(
                                            serde_json::json!({"type": "init_success"}).to_string(),
                                        ));
                                        continue;
                                    }

                                    // Handle subscribe (graphql-ws v5 uses "subscribe" instead of "start")
                                    if request.get("type") == Some(&serde_json::json!("subscribe")) {
                                        if let Some(payload) = request.get("payload") {
                                            let query = payload
                                                .get("query")
                                                .and_then(|v| v.as_str())
                                                .unwrap_or("");
                                            let variables = payload
                                                .get("variables")
                                                .and_then(|v| serde_json::from_value(v.clone()).ok())
                                                .unwrap_or_default();
                                            let operation_name = payload
                                                .get("operationName")
                                                .and_then(|v| v.as_str())
                                                .map(|s| s.to_string());
                                            let request_id = request.get("id").cloned();

                                            let mut graphql_request =
                                                async_graphql::Request::new(query).variables(variables);
                                            if let Some(op_name) = operation_name {
                                                graphql_request = graphql_request.operation_name(op_name);
                                            }

                                            // Execute subscription and stream results
                                            let schema_clone = schema.clone();
                                            let tx_clone = tx.clone();
                                            let request_id_clone = request_id.clone();
                                            tokio::spawn(async move {
                                                let mut stream = schema_clone.execute_stream(graphql_request);
                                                while let Some(response) = stream.next().await {
                                                    // Serialize the full GraphQL response
                                                    let response_json: serde_json::Value = serde_json::to_value(&response)
                                                        .unwrap_or_else(|_| serde_json::json!({}));

                                                    // Extract data and errors from response
                                                    let data = response_json.get("data").cloned().unwrap_or(serde_json::json!(null));
                                                    let errors = response_json.get("errors").cloned().unwrap_or(serde_json::json!([]));

                                                    // Format message for graphql-ws protocol
                                                    let message = serde_json::json!({
                                                        "id": request_id_clone.clone().unwrap_or(serde_json::json!(null)),
                                                        "type": "next",
                                                        "payload": {
                                                            "data": data,
                                                            "errors": errors
                                                        }
                                                    });

                                                    if tx_clone.send(Message::Text(message.to_string())).is_err() {
                                                        break;
                                                    }
                                                }
                                                
                                                // Send complete message when stream ends
                                                if let Some(id) = &request_id_clone {
                                                    let _ = tx_clone.send(Message::Text(
                                                        serde_json::json!({
                                                            "id": id,
                                                            "type": "complete"
                                                        }).to_string(),
                                                    ));
                                                }
                                            });
                                        }
                                        continue;
                                    }

                                    // Handle start (subscription) - older protocols use "start"
                                    if request.get("type") == Some(&serde_json::json!("start")) {
                                        if let Some(payload) = request.get("payload") {
                                            let query = payload
                                                .get("query")
                                                .and_then(|v| v.as_str())
                                                .unwrap_or("");
                                            let variables = payload
                                                .get("variables")
                                                .and_then(|v| serde_json::from_value(v.clone()).ok())
                                                .unwrap_or_default();
                                            let operation_name = payload
                                                .get("operationName")
                                                .and_then(|v| v.as_str())
                                                .map(|s| s.to_string());
                                            let request_id = request.get("id").cloned();

                                            let mut graphql_request =
                                                async_graphql::Request::new(query).variables(variables);
                                            if let Some(op_name) = operation_name {
                                                graphql_request = graphql_request.operation_name(op_name);
                                            }

                                            // Execute subscription and stream results
                                            let schema_clone = schema.clone();
                                            let tx_clone = tx.clone();
                                            let request_id_clone = request_id.clone();
                                            tokio::spawn(async move {
                                                let mut stream = schema_clone.execute_stream(graphql_request);
                                                while let Some(response) = stream.next().await {
                                                    // Serialize the full GraphQL response
                                                    let response_json: serde_json::Value = serde_json::to_value(&response)
                                                        .unwrap_or_else(|_| serde_json::json!({}));

                                                    // Extract data and errors from response
                                                    let data = response_json.get("data").cloned().unwrap_or(serde_json::json!(null));
                                                    let errors = response_json.get("errors").cloned().unwrap_or(serde_json::json!([]));

                                                    // Format message for both protocols
                                                    let mut message = serde_json::json!({
                                                        "type": "data",
                                                        "payload": {
                                                            "data": data,
                                                            "errors": errors
                                                        }
                                                    });
                                                    if let Some(id) = &request_id_clone {
                                                        message["id"] = id.clone();
                                                    }

                                                    if tx_clone.send(Message::Text(message.to_string())).is_err() {
                                                        break;
                                                    }
                                                }
                                                
                                                // Send complete message when stream ends
                                                if let Some(id) = &request_id_clone {
                                                    let _ = tx_clone.send(Message::Text(
                                                        serde_json::json!({
                                                            "type": "complete",
                                                            "id": id
                                                        }).to_string(),
                                                    ));
                                                }
                                            });
                                        }
                                        continue;
                                    }

                                    // Handle ping
                                    if request.get("type") == Some(&serde_json::json!("ping")) {
                                        let _ = tx.send(Message::Text(
                                            serde_json::json!({"type": "pong"}).to_string(),
                                        ));
                                        continue;
                                    }

                                    // Handle stop
                                    if request.get("type") == Some(&serde_json::json!("stop")) {
                                        if let Some(id) = request.get("id") {
                                            let _ = tx.send(Message::Text(
                                                serde_json::json!({
                                                    "type": "complete",
                                                    "id": id
                                                }).to_string(),
                                            ));
                                        }
                                        continue;
                                    }
                                    
                                    // Handle subscriptions-transport-ws connection_terminate
                                    if request.get("type") == Some(&serde_json::json!("connection_terminate")) {
                                        break;
                                    }
                                }
                            }
                    Ok(Message::Close(_)) => {
                        break;
                    }
                    Ok(Message::Ping(data)) => {
                        let _ = tx.send(Message::Pong(data));
                    }
                    Ok(Message::Pong(_)) => {
                        // Pong received, no action needed
                    }
                    Err(e) => {
                        error!("WebSocket error: {}", e);
                        break;
                    }
                    _ => {
                        // Ignore unexpected message types
                    }
                }
            }
            // Abort sender task when receiver loop ends
            sender_task.abort();
        }
    })
}

async fn graphql_sse_handler(
    Query(params): Query<std::collections::HashMap<String, String>>,
    State(schema): State<AppSchema>,
) -> Sse<impl futures::Stream<Item = Result<SseEvent, Infallible>>> {
    let query = params.get("query").cloned().unwrap_or_default();
    let variables = params
        .get("variables")
        .and_then(|v| serde_json::from_str(v).ok())
        .unwrap_or_default();
    let operation_name = params.get("operationName").cloned();

    let mut request = async_graphql::Request::new(query).variables(variables);
    if let Some(op_name) = operation_name {
        request = request.operation_name(op_name);
    }

    let stream = schema
        .execute_stream(request)
        .map(|response| {
            let data = serde_json::to_string(&response).unwrap_or_else(|_| "{}".to_string());
            Ok(SseEvent::default().data(data))
        });

    Sse::new(stream)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    // Get event-service URL from environment
    let event_service_url = std::env::var("EVENT_SERVICE_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());

    info!("Connecting to event-service at: {}", event_service_url);

    // Create gRPC client
    let event_client = EventServiceClient::connect(event_service_url)
        .await
        .map_err(|e| {
            error!("Failed to connect to event-service: {}", e);
            e
        })?;

    info!("Connected to event-service");

    let event_client = Arc::new(event_client);

    // Create GraphQL schema
    let schema = Arc::new(
        Schema::build(QueryRoot, EmptyMutation, SubscriptionRoot)
            .data(event_client)
            .finish(),
    );

    // Get server address
    let addr = std::env::var("GRAPHQL_SERVICE_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:8000".to_string())
        .parse()?;

    info!("Starting GraphQL server on {}", addr);

    // Build Axum router
    let app = Router::new()
        .route("/graphql", axum::routing::post(graphql_handler))
        .route("/graphql", get(graphql_ws_handler))  // WebSocket for Playground
        .route("/graphql-sse", get(graphql_sse_handler))  // SSE for other clients
        .route("/playground", get(graphql_playground))
        .with_state(schema);

    // Start server
    axum::Server::bind(&addr)
        .serve(app.into_make_service())
        .await?;

    Ok(())
}

