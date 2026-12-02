mod config;

use std::collections::HashMap;

use clap::{Parser, ValueEnum};
use futures::{SinkExt, StreamExt, stream::FuturesUnordered};
use log::{debug, error, info, warn};
use tokio::{
    io::{Error, ErrorKind},
    time::{Duration, sleep},
};
use utl::frame::{BoxEndpoint, Frame};

const RECONNECT_DELAY: Duration = Duration::from_secs(1);

enum RouterEvent {
    Received(usize, Option<std::io::Result<Frame>>),
    Reconnected(usize, std::io::Result<BoxEndpoint>),
    CtrlC,
}

async fn reconnect_endpoint(
    endpoint_config: &config::EndpointConfig,
    index: usize,
) -> (usize, std::io::Result<BoxEndpoint>) {
    sleep(RECONNECT_DELAY).await;
    (index, endpoint_config.create().await)
}

#[derive(ValueEnum, Debug, Clone)]
enum LogLevel {
    Debug,
    Info,
    Warning,
    Error,
}

#[derive(Parser, Debug)]
#[command(version = "1.0.0", about, long_about = None)]
struct Args {
    /// Config filename, defaults to omnicat.json
    name: Option<String>,

    /// Log level
    #[arg(short, long, value_enum, default_value = "warning")]
    log_level: LogLevel,
}

impl From<LogLevel> for log::LevelFilter {
    fn from(value: LogLevel) -> Self {
        match value {
            LogLevel::Debug => log::LevelFilter::Debug,
            LogLevel::Info => log::LevelFilter::Info,
            LogLevel::Warning => log::LevelFilter::Warn,
            LogLevel::Error => log::LevelFilter::Error,
        }
    }
}

#[tokio::main]
async fn main() -> tokio::io::Result<()> {
    let args = Args::parse();

    let mut clog = colog::default_builder();
    clog.filter(None, args.log_level.into());
    clog.init();

    let filename;
    if let Some(v) = args.name {
        filename = v;
    } else {
        filename = "omnicat.json".to_string();
    }

    let config_file = std::fs::File::open(&filename);
    if let Err(e) = config_file {
        error!("Failed to open file: {}", e);
        return Err(Error::from(ErrorKind::NotFound));
    }
    info!("CONFIG {} loaded", filename);

    let config: Result<config::Config, _> = serde_json::from_reader(config_file.unwrap());
    if let Err(e) = config {
        error!("Failed to load config: {}", e);
        return Err(Error::from(ErrorKind::InvalidData));
    }
    debug!("CONFIG {} parsed", filename);

    let config = config.unwrap();
    if let Err(e) = config.validate() {
        error!("Failed to create endpoints: {}", e);
        return Err(Error::from(ErrorKind::InvalidData));
    }
    debug!("CONFIG {} validated", filename);

    let endpoint_num = config.configs.len();
    let mut endpoints = Vec::with_capacity(endpoint_num);
    debug!("CREATE {} endpoints", endpoint_num);

    let mut names_map = HashMap::with_capacity(endpoint_num);
    for (i, config) in config.configs.iter().enumerate() {
        names_map.insert(config.name(), i);
    }

    let names_reverse_map: HashMap<_, _> = names_map.iter().map(|(k, &v)| (v.clone(), k)).collect();

    let mut destinations = HashMap::with_capacity(endpoint_num);
    for config_i in config.configs.iter() {
        let dests: Vec<_> = config_i
            .to()
            .iter()
            .map(|v| *names_map.get(v).unwrap())
            .collect();

        let &idx = names_map.get(&config_i.name()).unwrap();
        destinations.insert(idx, dests);
    }

    let mut creation_futures = FuturesUnordered::new();
    for (i, config) in config.configs.iter().enumerate() {
        creation_futures.push(async move {
            config
                .create()
                .await
                .map_err(|v| (v, config.name()))
                .map(|v| (v, i))
        });
    }

    while let Some(r) = creation_futures.next().await {
        match r {
            Ok(v) => {
                let name = names_reverse_map[&v.1];
                info!("CREATE {}", name);
                endpoints.push(v);
            }

            Err((e, name)) => {
                error!("CREATE failed for '{}': {}", name, e);
                return Err(e);
            }
        }
    }

    endpoints.sort_by(|a, b| a.1.cmp(&b.1));
    let mut endpoints: Vec<Option<BoxEndpoint>> = endpoints
        .into_iter()
        .map(|(endpoint, _)| Some(endpoint))
        .collect();
    let mut reconnect_futures = FuturesUnordered::new();

    loop {
        let event = {
            let mut read_futures: FuturesUnordered<_> = endpoints
                .iter_mut()
                .enumerate()
                .filter_map(|(i, endpoint)| endpoint.as_mut().map(|ep| (i, ep)))
                .map(|(i, ep)| async move { (i, ep.next().await) })
                .collect();

            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    RouterEvent::CtrlC
                }

                result = read_futures.next(), if !read_futures.is_empty() => {
                    let (index, frame) = result.expect("non-empty read futures disappeared");
                    RouterEvent::Received(index, frame)
                }

                result = reconnect_futures.next(), if !reconnect_futures.is_empty() => {
                    let (index, result) = result.expect("non-empty reconnect futures disappeared");
                    RouterEvent::Reconnected(index, result)
                }

                else => {
                    return Err(Error::new(
                        ErrorKind::NotConnected,
                        "no active endpoints and no pending reconnects",
                    ));
                }
            }
        };

        let (index, frame) = match event {
            RouterEvent::CtrlC => {
                info!("STOPPED router BY ctrl-c");
                break Ok(());
            }

            RouterEvent::Reconnected(index, Ok(endpoint)) => {
                info!("RECONNECTED {}", names_reverse_map[&index]);
                endpoints[index] = Some(endpoint);
                continue;
            }

            RouterEvent::Reconnected(index, Err(e)) => {
                warn!(
                    "RECONNECT failed for '{}': {}; retrying",
                    names_reverse_map[&index], e
                );
                let endpoint_config = &config.configs[index];
                reconnect_futures.push(reconnect_endpoint(endpoint_config, index));
                continue;
            }

            RouterEvent::Received(index, None) => {
                warn!(
                    "CONNECTION closed on '{}'; scheduling reconnect",
                    names_reverse_map[&index]
                );
                endpoints[index] = None;
                let endpoint_config = &config.configs[index];
                reconnect_futures.push(reconnect_endpoint(endpoint_config, index));
                continue;
            }

            RouterEvent::Received(index, Some(Err(e))) => {
                error!(
                    "RX error ON '{}': {}; scheduling reconnect",
                    names_reverse_map[&index], e
                );
                endpoints[index] = None;
                let endpoint_config = &config.configs[index];
                reconnect_futures.push(reconnect_endpoint(endpoint_config, index));
                continue;
            }

            RouterEvent::Received(index, Some(Ok(frame))) => (index, frame),
        };

        for &dest_index in destinations
            .get(&index)
            .expect("Failed to find existing endpoint")
        {
            let source_name = &names_reverse_map[&index];
            let dest_name = &names_reverse_map[&dest_index];

            debug!("FROM {} TO {}: {:?}", source_name, dest_name, frame.data);

            let Some(ep) = endpoints[dest_index].as_mut() else {
                warn!(
                    "DROP frame from '{}' for reconnecting endpoint '{}'",
                    source_name, dest_name
                );
                continue;
            };

            if let Err(e) = ep.feed(frame.clone()).await {
                error!("FEED error ON {}: {}", dest_name, e);
            }

            if let Err(e) = ep.flush().await {
                error!("FLUSH error ON {}: {}", dest_name, e);
            }
        }
    }
}
