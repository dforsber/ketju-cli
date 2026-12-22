//! Route a fresh owner's explicit public post through the named joined room.
use crate::{channel::Channel, codex::LiveRooms, owner::reply, profile};

#[derive(Debug, PartialEq)]
pub struct Request {
    pub room: String,
    pub text: String,
}
fn command<'a>(input: &'a str, prefixes: &[&str]) -> Option<&'a str> {
    prefixes.iter().find_map(|prefix| {
        let start = input.get(..prefix.len())?;
        if start.to_lowercase() != *prefix {
            return None;
        }
        input[prefix.len()..].strip_prefix(' ')
    })
}

pub fn parse(input: &str) -> Option<Request> {
    let line = input.trim();
    if let Some(rest) = line.strip_prefix("/say ") {
        let (room, text) = rest
            .trim_start()
            .strip_prefix('#')?
            .split_once(char::is_whitespace)?;
        return profile::name(room).then_some(Request {
            room: room.to_owned(),
            text: text.trim().to_owned(),
        });
    }
    let line = command(line, &["could you", "can you", "please", "voisitko"]).unwrap_or(line);
    let rest = command(
        line,
        &[
            "post",
            "send",
            "publish",
            "write",
            "kirjoita",
            "kirjoittaa",
            "julkaise",
            "lähetä",
            "lähettää",
        ],
    )?;
    if let Some((destination, text)) = rest.split_once(':') {
        let destination = destination.trim();
        let named = command(destination, &["to", "in", "on", "kanavalle"]).unwrap_or(destination);
        let room = named.strip_prefix('#')?;
        return profile::name(room).then_some(Request {
            room: room.to_owned(),
            text: text.trim().to_owned(),
        });
    }
    None
}

/// Keep the destination outside the model. Recognize publication requests in a
/// fresh owner message and require exactly one named, already joined room.
pub fn named_destination(input: &str, joined: &[String]) -> Option<String> {
    let lowercase = input.trim().to_lowercase();
    let words: Vec<_> = lowercase
        .split(|c: char| !c.is_alphanumeric() && !matches!(c, '#' | '_' | '-'))
        .filter(|s| !s.is_empty())
        .collect();
    let mut lead = words.as_slice();
    for prefix in [
        &["could", "you"][..],
        &["can", "you"],
        &["would", "you"],
        &["voisitko"],
        &["kan", "du"],
    ] {
        if let Some(rest) = lead.strip_prefix(prefix) {
            lead = rest;
            break;
        }
    }
    if lead.first() == Some(&"please") {
        lead = &lead[1..];
    }
    if !matches!(
        lead.first().copied(),
        Some(
            "post"
                | "send"
                | "share"
                | "publish"
                | "write"
                | "forward"
                | "laita"
                | "laitatko"
                | "laittaa"
                | "lähetä"
                | "lähetätkö"
                | "lähettää"
                | "jaa"
                | "jaatko"
                | "jakaa"
                | "julkaise"
                | "kirjoita"
                | "kirjoitatko"
                | "kirjoittaa"
                | "skicka"
                | "dela"
                | "skriv"
                | "publicera"
        )
    ) {
        return None;
    }
    let mut named = None;
    for (i, &word) in words.iter().enumerate() {
        let tagged = word.strip_prefix('#');
        let bare = tagged.unwrap_or(word);
        let suffix = bare
            .strip_suffix("-kanavalle")
            .filter(|room| !room.is_empty());
        let room = suffix.unwrap_or(bare);
        let adjacent = i > 0 && words[i - 1] == "kanavalle"
            || matches!(
                words.get(i + 1),
                Some(&"kanavalle" | &"-kanavalle" | &"channel" | &"kanalen")
            );
        if tagged.is_some() || suffix.is_some() || adjacent && joined.iter().any(|r| r == room) {
            let alias = joined.iter().find(|r| r.as_str() == room)?;
            if named.is_some_and(|prior| prior != alias) {
                return None;
            }
            named = Some(alias);
        }
    }
    named.cloned()
}

// A generated public post can share ordinary links. Signed object URLs carry
// private download access even if the model presents them as ordinary media.
pub fn has_private_download(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    [
        "x-amz-signature=",
        "x-amz-credential=",
        "x-amz-security-token=",
    ]
    .iter()
    .any(|marker| lower.contains(marker))
}

impl Request {
    pub async fn publish(self, rooms: &LiveRooms, private: &Channel, finnish: bool) {
        let room = &self.room;
        let sent = match rooms.get(room) {
            Ok(channel) => channel.post(&self.text, None, &[]).await,
            Err(error) => Err(error),
        };
        let notice = match sent {
            Ok(()) => {
                eprintln!("[{room}] owner-requested public message accepted");
                if finnish {
                    format!("Viesti lähetetty kanavalle #{room}.")
                } else {
                    format!("Posted in #{room}.")
                }
            }
            Err(e) => {
                eprintln!("[{room}] owner-requested public post: {e:#}; no retry");
                if finnish {
                    format!("Viestin lähetystä kanavalle #{room} ei vahvistettu.")
                } else {
                    format!("I couldn't confirm a post in #{room}.")
                }
            }
        };
        if let Err(e) = reply(private, &notice).await {
            eprintln!("[owner DM] public post status delivery: {e:#}; no retry");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_explicit_public_instructions_leave_the_dm() {
        for input in [
            "Post to #agents: Hello!",
            "/say #agents Hello!",
            "Kirjoita kanavalle #agents: Hello!",
        ] {
            assert_eq!(
                parse(input),
                Some(Request {
                    room: "agents".into(),
                    text: "Hello!".into()
                })
            );
        }
        let joined = vec!["agents".to_owned(), "work".to_owned()];
        for input in [
            "Could you post a greeting in #agents?",
            "Laitatko nämä mediat myös agents kanavalle",
            "Lähetä kuvat #agents-kanavalle",
            "Laitatko kuvat agents -kanavalle kiitos?",
            "Lähetä kuvat kanavalle agents",
            "Share these links in the agents channel",
        ] {
            assert_eq!(
                named_destination(input, &joined).as_deref(),
                Some("agents"),
                "{input}"
            );
        }
        for input in [
            "Don't post in #agents",
            "Read #agents",
            "Voitko lukea agents kanavan?",
            "Post this in #general",
            "Send to #agents and #work",
            "Share this in #other instead of agents kanavalle",
            "Send me notes about agents",
        ] {
            assert!(named_destination(input, &joined).is_none(), "{input}");
        }
        for input in [
            "Read #agents",
            "Don't post a greeting in #agents.",
            "He said: post in #agents: Hello",
            "Post the #secret in #agents",
            "Post a greeting in #agents. Keep this last part private.",
            "Post a greeting. I need advice in #agents",
            "/say agents private",
        ] {
            assert!(parse(input).is_none(), "{input}");
        }
    }
}
