use std::collections::HashSet;
use std::net::SocketAddr;
use tokio::io;
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use utl::serial::EndpointSerial;
use utl::tcp::EndpointTcp;
use utl::{frame::BoxEndpoint, udp::EndpointUdp};
use log::debug;

#[derive(serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EndpointKind {
    Udp,
    Tcp,
    Serial,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EndpointRole {
    Server,
    Client,
}

#[derive(serde::Deserialize)]
pub struct EndpointConfig {
    kind: EndpointKind,
    name: String,

    #[serde(default = "role_default")]
    role: EndpointRole,

    addr: String,

    #[serde(default = "baud_default")]
    baud: u32,

    #[serde(default = "bufsize_default")]
    bufsize: usize,

    to: Vec<String>,
}

fn bufsize_default() -> usize {
    return 1500;
}

fn baud_default() -> u32 {
    return 115200;
}

fn role_default() -> EndpointRole {
    return EndpointRole::Server;
}

#[derive(serde::Deserialize)]
pub struct Config {
    pub configs: Vec<EndpointConfig>,
}

pub enum ConfigError {
    RepeatingName(String),
    NonExistingDestination(String),
    Loop(String),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use ConfigError::*;

        match self {
            RepeatingName(s) => write!(f, "repeating name '{}'", s),
            NonExistingDestination(s) => write!(f, "non-existent destination '{}'", s),
            Loop(s) => write!(f, "endpoint is itself's destination: '{}'", s),
        }
    }
}

impl Config {
    pub fn validate(&self) -> Result<(), ConfigError> {
        let mut names = HashSet::new();

        for config in self.configs.iter() {
            let name = &config.name;
            if names.contains(name) {
                return Err(ConfigError::RepeatingName(name.clone()));
            }
            names.insert(name);

            for dst in config.to.iter() {
                if dst == name {
                    return Err(ConfigError::Loop(name.clone()));
                }
            }
        }

        for config in self.configs.iter() {
            for dst in config.to.iter() {
                if !names.contains(dst) {
                    return Err(ConfigError::NonExistingDestination(dst.clone()));
                }
            }
        }

        Ok(())
    }
}

impl EndpointConfig {
    pub async fn create(&self) -> io::Result<BoxEndpoint> {
        match self.kind {
            EndpointKind::Udp => self.create_udp().await,
            EndpointKind::Tcp => self.create_tcp().await,
            EndpointKind::Serial => self.create_serial().await,
        }
    }

    pub fn name(&self) -> String {
        return self.name.clone();
    }

    pub fn to(&self) -> &Vec<String> {
        return &self.to;
    }

    async fn create_udp(&self) -> io::Result<BoxEndpoint> {
        let sock;
        match self.role {
            EndpointRole::Server => {
                debug!("CREATE UDP {}: SERVER", &self.name);
                sock = UdpSocket::bind(&self.addr).await;
            }

            EndpointRole::Client => {
                debug!("CREATE UDP {}: CLIENT", &self.name);
                sock = UdpSocket::bind("0.0.0.0:0").await;
            }
        };
        debug!("CREATE UDP {}: {}", &self.name, &self.addr);

        if let Err(e) = sock {
            return Err(e);
        }

        let sock = sock.unwrap();
        match self.role {
            EndpointRole::Server => {
                return Ok(Box::pin(EndpointUdp::new(sock, self.bufsize)));
            }

            EndpointRole::Client => {
                let addr = self.addr.parse::<SocketAddr>();
                
                match addr {
                    Err(_) => 
                        return Err(io::Error::from(io::ErrorKind::InvalidInput)),

                    Ok(v) => 
                        return Ok(Box::pin(EndpointUdp::new_client(sock, v, self.bufsize))),
                }
            }
        }
    }

    async fn create_tcp(&self) -> io::Result<BoxEndpoint> {
        let addr = match self.addr.parse::<SocketAddr>() {
            Ok(v) => v,
            Err(_) => {
                return Err(io::Error::from(io::ErrorKind::InvalidInput));
            }
        };

        let stream = match self.role {
            EndpointRole::Server => {
                debug!("CREATE TCP {}: SERVER", &self.name);
                let listener = TcpListener::bind(addr).await?;
                listener.accept().await?.0
            }

            EndpointRole::Client => {
                debug!("CREATE TCP {}: CLIENT", &self.name);
                TcpStream::connect(addr).await?
            },
        };
        debug!("CREATE TCP {}: {}", &self.name, &self.addr);

        Ok(Box::pin(EndpointTcp::new(stream, self.bufsize)))
    }

    async fn create_serial(&self) -> io::Result<BoxEndpoint> {
        let builder = tokio_serial::new(self.addr.clone(), self.baud);
        let stream = tokio_serial::SerialStream::open(&builder)
            .map_err(io::Error::other)?;
        debug!("CREATE SERIAL {}: {}", &self.name, &self.addr);
        Ok(Box::pin(EndpointSerial::new(stream, self.bufsize)))
    }
}
