use std::{env, time::Duration};

use anyhow::Result;
use reqwest;
use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, QoS, Transport};
use tokio::time;
use tokio_rustls::rustls::ClientConfig;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

#[derive(serde::Deserialize, Debug)]
struct SensorMsg {
    humidity: f64,
    temperature: f64,
}

const TOPIC: &str = "zig-home/street";

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("info".parse().unwrap()))
        .init();

    let host = env::var("MQTT_HOST").expect("MQTT_HOST must be set");
    let port: u16 = env::var("MQTT_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8883); // TLS обычно на 8883, не 1883
    let token = env::var("NTFY_TOKEN").expect("Не задана переменная окружения NTFY_TOKEN");

    info!("Connecting to MQTT broker at {}:{}", host, port);

    let mut mqttoptions = MqttOptions::new("test-1", &host, port);
    mqttoptions.set_keep_alive(Duration::from_secs(30)); // 5 сек слишком мало

    if let (Ok(user), Ok(pass)) = (env::var("MQTT_USERNAME"), env::var("MQTT_PASSWORD")) {
        mqttoptions.set_credentials(user, pass);
    }

    // TLS конфигурация
    let mut root_cert_store = tokio_rustls::rustls::RootCertStore::empty();
    let certs = rustls_native_certs::load_native_certs().expect("could not load platform certs");
    let (added, failed) = root_cert_store.add_parsable_certificates(certs);
    info!("Loaded {} certs, {} failed", added, failed);

    let client_config = ClientConfig::builder()
        .with_root_certificates(root_cert_store)
        .with_no_client_auth();

    mqttoptions.set_transport(Transport::tls_with_config(client_config.into()));

    let (client, mut eventloop) = AsyncClient::new(mqttoptions, 10);
    let rclient = reqwest::Client::new();

    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Incoming::ConnAck(ack))) => {
                info!("Connected: {:?}", ack);
                // Подписываемся ПОСЛЕ подключения
                if let Err(e) = client.subscribe(TOPIC, QoS::AtLeastOnce).await {
                    error!("Failed to subscribe: {e}");
                }
            }

            Ok(Event::Incoming(Incoming::Publish(p))) => {
                if p.topic == TOPIC {
                    match serde_json::from_slice::<SensorMsg>(&p.payload) {
                        Ok(msg) => {
                            info!(
                                "Температура: {:.1} °C, Влажность: {:.1} %",
                                msg.temperature, msg.humidity
                            );
                            let response = rclient
                                .post("https://ntfy.iot-hub.icu/tbot")
                                .header("Authorization", format!("Bearer {}", token))
                                .body(msg.temperature.to_string())
                                .header("Title", "Защищенное уведомление")
                                .header("Priority", "high")
                                .send()
                                .await?;
                            info!("Ntfy send: {}", response.status());
                        }
                        Err(e) => {
                            // Логируем raw payload для отладки
                            let raw = String::from_utf8_lossy(&p.payload);
                            error!("JSON parse error: {e}, payload: {raw}");
                        }
                    }
                }
            }

            Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                info!("Subscribed: {:?}", ack);
            }

            Ok(_) => {}

            Err(e) => {
                warn!("Connection error: {e:?}, reconnecting in 5s...");
                time::sleep(Duration::from_secs(5)).await;
                // eventloop автоматически переподключится
            }
        }
    }
}
