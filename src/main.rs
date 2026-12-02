mod config;

use std::collections::HashMap;

use clap::{Parser, ValueEnum};
use futures::{SinkExt, StreamExt, stream::FuturesUnordered};
use log::{debug, error, info, warn};
use tokio::io::{Error, ErrorKind};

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
    let mut endpoints: Vec<_> = endpoints.iter_mut().map(|(v, _)| v).collect();

    let mut deactivated_endpoints = vec![false; endpoint_num];

    loop {
        let (index, frame) = {
            let mut futures: FuturesUnordered<_> = endpoints
                .iter_mut()
                .enumerate()
                .filter(|(i, _)| !deactivated_endpoints[*i])
                .map(|(i, v)| async move {
                    return (i, v.next().await);
                })
                .collect();

            match futures.next().await {
                Some(x) => x,
                None => continue,
            }
        };

        if frame.is_none() {
            deactivated_endpoints[index] = true;
            warn!("DEACTIVATED {} due to connection being closed", names_reverse_map[&index]);
            continue;
        }

        let frame = frame.unwrap();
        if let Err(e) = frame {
            error!("RX error: {}", e);
            break;
        }

        let frame = frame.unwrap();
        for &dest_index in destinations
            .get(&index)
            .expect("Failed to find existing endpoint")
        {
            let ep = &mut endpoints[dest_index];
            let source_name = &names_reverse_map[&index];
            let dest_name = &names_reverse_map[&dest_index];

            debug!("FROM {} TO {}: {:?}", source_name, dest_name, frame.data);

            if let Err(e) = ep.feed(frame.clone()).await {
                error!("FEED error ON {}: {}", dest_name, e);
            }

            if let Err(e) = ep.flush().await {
                error!("FLUSH error ON {}: {}", dest_name, e);
            }
        }
    }

    Ok(())
}
