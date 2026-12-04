/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
//! How nvdebug reaches one device.

use std::fmt;
use std::net::IpAddr;
use std::num::NonZeroU16;
use std::str::FromStr;

use rustls_pki_types::DnsName;
use secrecy::{ExposeSecret, SecretString};

use crate::Error;

/// The key under which nvdebug's DUT file keeps per-file defaults. A target
/// of this name would be read as defaults, not as a device.
pub const DUT_DEFAULTS_KEY: &str = "DUT_Defaults";

/// Where a device's service is: an IP address or a DNS name. nvdebug
/// resolves a name itself when it connects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Host {
    Ip(IpAddr),
    Name(DnsName<'static>),
}

impl Host {
    /// An IP address, or else a DNS name: dot-separated labels of letters,
    /// digits, `-` and `_`, the last label not all digits. Brackets, a port,
    /// a user and a path are refused, and so is an IPv6 zone id: a zone
    /// names an interface of the caller's own host, and RMS reaches devices
    /// over routable addresses.
    pub fn parse(text: &str) -> Result<Self, Error> {
        if let Ok(ip) = text.parse::<IpAddr>() {
            return Ok(Self::Ip(ip));
        }

        DnsName::try_from(text.to_owned())
            .map(Self::Name)
            .map_err(Error::invalid(
                "host",
                "expected an IP address or a DNS name",
            ))
    }
}

impl FromStr for Host {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Error> {
        Self::parse(text)
    }
}

impl fmt::Display for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ip(ip) => ip.fmt(f),
            Self::Name(name) => f.write_str(name.as_ref()),
        }
    }
}

/// How nvdebug checks the BMC's TLS certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BmcTls {
    /// Verify the certificate against the trust store of the host nvdebug
    /// runs on. nvdebug makes the check, and how it matches the BMC's name
    /// or address to the certificate is nvdebug's.
    SystemCa,

    /// Accept any certificate.
    Insecure,
}

impl BmcTls {
    pub(crate) const fn dut_value(self) -> &'static str {
        match self {
            Self::SystemCa => "system_ca",
            Self::Insecure => "insecure",
        }
    }

    pub(crate) const fn verifies(self) -> bool {
        match self {
            Self::SystemCa => true,
            Self::Insecure => false,
        }
    }
}

/// A login on one of a device's services: the address, the port, a user and
/// a password. A BMC's Redfish service takes one, and so does a host's SSH.
#[derive(Debug, Clone)]
pub struct Login {
    host: Host,
    port: NonZeroU16,
    user: String,
    password: SecretString,
}

impl Login {
    /// `port` has no default here: nvdebug's own defaults (443 for Redfish,
    /// 22 for SSH) would reach a service on another port without a word.
    pub fn new(
        host: Host,
        port: NonZeroU16,
        user: String,
        password: SecretString,
    ) -> Result<Self, Error> {
        if user.is_empty() {
            return Err(Error::new_invalid(
                "login user",
                "expected a non-empty username",
            ));
        }
        if password.expose_secret().is_empty() {
            return Err(Error::new_invalid(
                "login password",
                "expected a non-empty password",
            ));
        }

        Ok(Self {
            host,
            port,
            user,
            password,
        })
    }

    pub(crate) fn host(&self) -> &Host {
        &self.host
    }

    pub(crate) fn port(&self) -> NonZeroU16 {
        self.port
    }

    pub(crate) fn user(&self) -> &str {
        &self.user
    }

    pub(crate) fn password(&self) -> &SecretString {
        &self.password
    }
}

/// How nvdebug reaches one device: a Redfish login on its BMC, and how it
/// checks the BMC's certificate.
#[derive(Debug, Clone)]
pub struct Bmc {
    login: Login,
    tls: BmcTls,
}

impl Bmc {
    /// `tls` has no default here: nvdebug's own default accepts any
    /// certificate.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::num::NonZeroU16;
    ///
    /// use nvdebug_cli::{Bmc, BmcTls, Host, Login};
    /// use secrecy::SecretString;
    ///
    /// const REDFISH: NonZeroU16 = NonZeroU16::new(443).unwrap();
    ///
    /// let login = Login::new(
    ///     Host::parse("bmc-07.example.com")?,
    ///     REDFISH,
    ///     "admin".to_owned(),
    ///     SecretString::from("password"),
    /// )?;
    /// // Verify the BMC's certificate. `BmcTls::Insecure` accepts any.
    /// let bmc = Bmc::new(login, BmcTls::SystemCa);
    /// # Ok::<(), nvdebug_cli::Error>(())
    /// ```
    pub fn new(login: Login, tls: BmcTls) -> Self {
        Self { login, tls }
    }

    pub(crate) fn login(&self) -> &Login {
        &self.login
    }

    pub(crate) fn tls(&self) -> BmcTls {
        self.tls
    }
}
