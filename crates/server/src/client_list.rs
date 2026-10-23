//! CLIENT LIST filters.
use super::*;

#[derive(Default)]
struct ClientFilter {
    ids: Option<Vec<u64>>,
    not_ids: Option<Vec<u64>>,
    max_age: i64,
    idle: i64,
    client_type: Option<u8>,
    not_type: Option<u8>,
    addr: Option<Vec<u8>>,
    not_addr: Option<Vec<u8>>,
    laddr: Option<Vec<u8>>,
    not_laddr: Option<Vec<u8>>,
    user: bool,
    not_user: bool,
    skipme: bool,
    flags: Option<Vec<u8>>,
    not_flags: Option<Vec<u8>>,
    name: Option<Vec<u8>>,
    not_name: Option<Vec<u8>>,
    lib_name: Option<Vec<u8>>,
    not_lib_name: Option<Vec<u8>>,
    lib_ver: Option<Vec<u8>>,
    not_lib_ver: Option<Vec<u8>>,
    db: Option<u32>,
    not_db: Option<u32>,
    capa: Option<Vec<u8>>,
    not_capa: Option<Vec<u8>>,
    ip: Option<Vec<u8>>,
    not_ip: Option<Vec<u8>>,
}

const TYPE_NORMAL: u8 = 0;
const TYPE_REPLICA: u8 = 1;
const TYPE_PUBSUB: u8 = 2;
const TYPE_PRIMARY: u8 = 3;

// port of valkey-9.1.2 networking.c:getClientTypeByName
fn client_type_by_name(name: &[u8]) -> Option<u8> {
    [
        (b"normal".as_slice(), TYPE_NORMAL),
        (b"slave", TYPE_REPLICA),
        (b"replica", TYPE_REPLICA),
        (b"pubsub", TYPE_PUBSUB),
        (b"master", TYPE_PRIMARY),
        (b"primary", TYPE_PRIMARY),
    ]
    .into_iter()
    .find(|(known, _)| eq(known, name))
    .map(|(_, kind)| kind)
}

fn text(value: &[u8]) -> String {
    String::from_utf8_lossy(value).into_owned()
}

// port of valkey-9.1.2 networking.c:parseClientFiltersOrReply
fn parse_client_filters(a: &[Vec<u8>], mut index: usize) -> Result<ClientFilter, Vec<u8>> {
    let mut filter = ClientFilter::default();
    let int_error = |message: &str| err(format!("ERR {message}").as_bytes());
    while index < a.len() {
        let more = a.len() > index + 1;
        let name = a[index].to_ascii_lowercase();
        let value = a.get(index + 1);
        match (name.as_slice(), more) {
            (b"id" | b"not-id", _) => {
                let list = if name == b"id" {
                    filter.ids.get_or_insert_with(Vec::new)
                } else {
                    filter.not_ids.get_or_insert_with(Vec::new)
                };
                index += 1;
                while index < a.len() {
                    let Some(id) = string2ll(&a[index]) else {
                        break;
                    };
                    if id < 1 {
                        return Err(int_error("client-id should be greater than 0"));
                    }
                    list.push(id as u64);
                    index += 1;
                }
            }
            (b"maxage", true) => {
                let Some(maxage) = string2ll_loose(value.unwrap()) else {
                    return Err(int_error("maxage is not an integer or out of range"));
                };
                if maxage <= 0 {
                    return Err(int_error("maxage should be greater than 0"));
                }
                filter.max_age = maxage;
                index += 2;
            }
            (b"type" | b"not-type", true) => {
                let Some(kind) = client_type_by_name(value.unwrap()) else {
                    return Err(err(format!(
                        "ERR Unknown client type '{}'",
                        text(value.unwrap())
                    )
                    .as_bytes()));
                };
                if name == b"type" {
                    filter.client_type = Some(kind);
                } else {
                    filter.not_type = Some(kind);
                }
                index += 2;
            }
            (b"addr", true) => {
                filter.addr = value.cloned();
                index += 2;
            }
            (b"not-addr", true) => {
                filter.not_addr = value.cloned();
                index += 2;
            }
            (b"laddr", true) => {
                filter.laddr = value.cloned();
                index += 2;
            }
            (b"not-laddr", true) => {
                filter.not_laddr = value.cloned();
                index += 2;
            }
            (b"user" | b"not-user", true) => {
                if !eq(value.unwrap(), b"default") {
                    return Err(err(
                        format!("ERR No such user '{}'", text(value.unwrap())).as_bytes()
                    ));
                }
                if name == b"user" {
                    filter.user = true;
                } else {
                    filter.not_user = true;
                }
                index += 2;
            }
            (b"skipme", true) => {
                let value = value.unwrap();
                if eq(value, b"yes") {
                    filter.skipme = true;
                } else if eq(value, b"no") {
                    filter.skipme = false;
                } else {
                    return Err(syntax());
                }
                index += 2;
            }
            (b"idle", true) => {
                let Some(idle) = string2ll_loose(value.unwrap()) else {
                    return Err(int_error("idle is not an integer or out of range"));
                };
                if idle <= 0 {
                    return Err(int_error("idle should be greater than 0"));
                }
                filter.idle = idle;
                index += 2;
            }
            (b"flags" | b"not-flags", true) => {
                let value = value.unwrap();
                if value
                    .iter()
                    .any(|flag| !b"OSMPxbtRBdcuAUreTIiEN".contains(flag))
                {
                    let which = if name == b"flags" {
                        "provided filter"
                    } else {
                        "NOT-FLAGS filter"
                    };
                    return Err(err(format!(
                        "ERR Unknown flags found in the {which}: {}",
                        text(value)
                    )
                    .as_bytes()));
                }
                if name == b"flags" {
                    filter.flags = Some(value.clone());
                } else {
                    filter.not_flags = Some(value.clone());
                }
                index += 2;
            }
            (b"name", true) => {
                filter.name = value.cloned();
                index += 2;
            }
            (b"not-name", true) => {
                filter.not_name = value.cloned();
                index += 2;
            }
            (b"lib-name", true) => {
                filter.lib_name = value.cloned();
                index += 2;
            }
            (b"not-lib-name", true) => {
                filter.not_lib_name = value.cloned();
                index += 2;
            }
            (b"lib-ver", true) => {
                filter.lib_ver = value.cloned();
                index += 2;
            }
            (b"not-lib-ver", true) => {
                filter.not_lib_ver = value.cloned();
                index += 2;
            }
            (b"db" | b"not-db", true) => {
                let label = if name == b"db" { "DB" } else { "NOT-DB" };
                let Some(db) =
                    string2ll_loose(value.unwrap()).filter(|n| i32::try_from(*n).is_ok())
                else {
                    return Err(int_error(&format!(
                        "{label} is not an integer or out of range"
                    )));
                };
                if !(0..DB_COUNT as i64).contains(&db) {
                    return Err(err(format!(
                        "ERR {label} number should be between 0 and {}",
                        DB_COUNT - 1
                    )
                    .as_bytes()));
                }
                if name == b"db" {
                    filter.db = Some(db as u32);
                } else {
                    filter.not_db = Some(db as u32);
                }
                index += 2;
            }
            (b"capa" | b"not-capa", true) => {
                let value = value.unwrap();
                if value.iter().any(|capability| *capability != b'r') {
                    let which = if name == b"capa" {
                        "provided filter"
                    } else {
                        "NOT-CAPA filter"
                    };
                    return Err(err(format!(
                        "ERR Unknown capa found in the {which}: {}",
                        text(value)
                    )
                    .as_bytes()));
                }
                if name == b"capa" {
                    filter.capa = Some(value.clone());
                } else {
                    filter.not_capa = Some(value.clone());
                }
                index += 2;
            }
            (b"ip", true) => {
                filter.ip = value.cloned();
                index += 2;
            }
            (b"not-ip", true) => {
                filter.not_ip = value.cloned();
                index += 2;
            }
            _ => return Err(syntax()),
        }
    }
    Ok(filter)
}

// getLongLongFromObjectOrReply (string2ll without the shared-integer shortcuts)
fn string2ll_loose(value: &[u8]) -> Option<i64> {
    std::str::from_utf8(value)
        .ok()?
        .parse()
        .ok()
        .filter(|n: &i64| n.to_string().as_bytes() == value)
}

fn peer_id(client: &Client) -> String {
    client
        .socket
        .as_ref()
        .and_then(|socket| socket.peer_addr().ok())
        .map_or_else(|| "unknown:0".to_string(), |addr| addr.to_string())
}

fn sock_name(client: &Client) -> String {
    client
        .socket
        .as_ref()
        .and_then(|socket| socket.local_addr().ok())
        .map_or_else(|| "unknown:0".to_string(), |addr| addr.to_string())
}

// port of valkey-9.1.2 networking.c:clientMatchesFlagFilter
fn matches_flag_filter(client: &Client, filter: &[u8]) -> bool {
    filter.iter().all(|flag| match flag {
        b'S' => client.replica,
        b'x' => client.transaction.is_some(),
        b'b' => client.blocking.state.is_some(),
        b'u' => client.blocking.unblocked,
        b'T' => client.blocking.no_touch,
        b'N' => {
            !client.replica
                && client.transaction.is_none()
                && client.blocking.state.is_none()
                && !client.blocking.unblocked
                && !client.blocking.no_touch
        }
        _ => false,
    })
}

// port of valkey-9.1.2 networking.c:clientMatchesIpFilter
fn matches_ip_filter(client: &Client, ip: &[u8]) -> bool {
    let peer = peer_id(client);
    let mut peer = peer.as_bytes();
    if peer.first() == Some(&b'[') {
        peer = &peer[1..];
    }
    let Some(mut rest) = peer.strip_prefix(ip) else {
        return false;
    };
    if rest.first() == Some(&b']') {
        rest = &rest[1..];
    }
    let Some(port) = rest.strip_prefix(b":") else {
        return false;
    };
    port.first() != Some(&b'0')
}

fn client_type(client: &Client) -> u8 {
    if client.replica {
        TYPE_REPLICA
    } else {
        TYPE_NORMAL
    }
}

impl Server {
    // port of valkey-9.1.2 networking.c:clientMatchesFilter
    fn client_matches_filter(
        &self,
        client: &Client,
        current: &Client,
        filter: &ClientFilter,
        now_secs: i64,
        ctime: i64,
        last_interaction: i64,
    ) -> bool {
        let same = |value: &Option<Vec<u8>>, actual: &str| {
            value
                .as_ref()
                .is_some_and(|v| v.as_slice() == actual.as_bytes())
        };
        if filter.addr.is_some() && !same(&filter.addr, &peer_id(client)) {
            return false;
        }
        if filter.laddr.is_some() && !same(&filter.laddr, &sock_name(client)) {
            return false;
        }
        if filter
            .client_type
            .is_some_and(|kind| client_type(client) != kind)
        {
            return false;
        }
        if filter
            .ids
            .as_ref()
            .is_some_and(|ids| !ids.contains(&client.id))
        {
            return false;
        }
        if filter.skipme && client.id == current.id {
            return false;
        }
        if filter.max_age != 0 && now_secs - ctime < filter.max_age {
            return false;
        }
        if filter.idle != 0 && now_secs - last_interaction < filter.idle {
            return false;
        }
        if filter
            .flags
            .as_ref()
            .is_some_and(|f| !matches_flag_filter(client, f))
        {
            return false;
        }
        if filter.name.is_some() && client.name != filter.name {
            return false;
        }
        if filter.lib_name.is_some() && client.lib_name != filter.lib_name {
            return false;
        }
        if filter.lib_ver.is_some() && client.lib_ver != filter.lib_ver {
            return false;
        }
        if filter.db.is_some_and(|db| client.db != db) {
            return false;
        }
        if filter.capa.as_ref().is_some_and(|capa| !capa.is_empty()) {
            // No client advertises a capability (the redirect capability is replica-only).
            return false;
        }
        if filter
            .ip
            .as_ref()
            .is_some_and(|ip| !matches_ip_filter(client, ip))
        {
            return false;
        }
        if filter.not_addr.is_some() && same(&filter.not_addr, &peer_id(client)) {
            return false;
        }
        if filter.not_laddr.is_some() && same(&filter.not_laddr, &sock_name(client)) {
            return false;
        }
        if filter
            .not_type
            .is_some_and(|kind| client_type(client) == kind)
        {
            return false;
        }
        if filter
            .not_ids
            .as_ref()
            .is_some_and(|ids| ids.contains(&client.id))
        {
            return false;
        }
        if filter.not_user {
            return false;
        }
        if filter
            .not_flags
            .as_ref()
            .is_some_and(|f| matches_flag_filter(client, f))
        {
            return false;
        }
        if filter.not_name.is_some() && client.name == filter.not_name {
            return false;
        }
        if filter.not_lib_name.is_some() && client.lib_name == filter.not_lib_name {
            return false;
        }
        if filter.not_lib_ver.is_some() && client.lib_ver == filter.not_lib_ver {
            return false;
        }
        if filter.not_db.is_some_and(|db| client.db == db) {
            return false;
        }
        if filter.not_capa.as_ref().is_some_and(|capa| capa.is_empty()) {
            // An empty capability list matches every client.
            return false;
        }
        if filter
            .not_ip
            .as_ref()
            .is_some_and(|ip| matches_ip_filter(client, ip))
        {
            return false;
        }
        let _ = ctime;
        true
    }

    // port of valkey-9.1.2 networking.c:clientListCommand
    pub(super) fn client_list(&self, current: &Client, a: &[Vec<u8>]) -> Vec<u8> {
        let filter = if a.len() > 3 {
            match parse_client_filters(a, 2) {
                Ok(filter) => Some(filter),
                Err(reply) => return reply,
            }
        } else if a.len() != 2 {
            return syntax();
        } else {
            None
        };
        let mut clients = self.clients.values().collect::<Vec<_>>();
        clients.push(current);
        clients.sort_unstable_by_key(|client| client.id);
        let now_secs = (self.now_ms / 1000).max(0);
        let mut response = String::new();
        for client in clients {
            if let Some(filter) = &filter {
                let (ctime, last) = (client.connected_at, client.last_interaction);
                if !self.client_matches_filter(client, current, filter, now_secs, ctime, last) {
                    continue;
                }
            }
            response.push_str(&self.client_info_line(client));
            response.push('\n');
        }
        bulk(response.as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(parts: &[&[u8]]) -> Result<ClientFilter, Vec<u8>> {
        let mut args = vec![b"CLIENT".to_vec(), b"LIST".to_vec()];
        args.extend(parts.iter().map(|part| part.to_vec()));
        parse_client_filters(&args, 2)
    }

    #[test]
    fn id_filters_take_every_following_integer() {
        let filter = parse(&[b"ID", b"5", b"6", b"TYPE", b"normal"]).unwrap();
        assert_eq!(filter.ids, Some(vec![5, 6]));
        assert_eq!(filter.client_type, Some(TYPE_NORMAL));
        assert_eq!(
            parse(&[b"ID", b"0"]).err(),
            Some(err(b"ERR client-id should be greater than 0"))
        );
    }

    #[test]
    fn filter_errors_match_networking_c() {
        for (parts, message) in [
            (
                &[b"TYPE".as_slice(), b"x"][..],
                "ERR Unknown client type 'x'",
            ),
            (&[b"USER", b"nobody"], "ERR No such user 'nobody'"),
            (&[b"DB", b"16"], "ERR DB number should be between 0 and 15"),
            (
                &[b"NOT-DB", b"x"],
                "ERR NOT-DB is not an integer or out of range",
            ),
            (
                &[b"FLAGS", b"Z"],
                "ERR Unknown flags found in the provided filter: Z",
            ),
            (
                &[b"NOT-CAPA", b"q"],
                "ERR Unknown capa found in the NOT-CAPA filter: q",
            ),
            (&[b"MAXAGE", b"0"], "ERR maxage should be greater than 0"),
            (
                &[b"IDLE", b"x"],
                "ERR idle is not an integer or out of range",
            ),
            (&[b"SKIPME", b"maybe"], "ERR syntax error"),
            (&[b"NAME"], "ERR syntax error"),
        ] {
            assert_eq!(
                parse(parts).err(),
                Some(err(message.as_bytes())),
                "{parts:?}"
            );
        }
    }
}
