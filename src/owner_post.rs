//! Only an explicit instruction in a new, authenticated owner DM can cross
//! into a public room. The public composer gets the selected task by itself.
use crate::{channel::Channel, codex::LiveRooms, community::Input, owner::reply, profile};
use anyhow::{Context, Result, ensure};
use tokio::sync::oneshot;

#[derive(Debug, PartialEq)]
pub enum Content {
    Verbatim(String),
    Compose(String),
}
#[derive(Debug, PartialEq)]
pub struct Request {
    pub room: String,
    pub content: Content,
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
            content: Content::Verbatim(text.trim().to_owned()),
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
            content: Content::Verbatim(text.trim().to_owned()),
        });
    }
    // A single imperative ending in a named destination requests a new
    // public composition. Other sentences and quoted history stay private.
    let (task, dest) = rest.trim_end_matches(['?', '.', '!']).rsplit_once(" #")?;
    let (task, preposition) = task.rsplit_once(' ')?;
    if !matches!(preposition, "in" | "to" | "on" | "kanavalle")
        || !profile::name(dest)
        || task.trim().is_empty()
        || task.contains(['#', '\n', '\r', '.', '?', '!', ';', ':'])
    {
        return None;
    }
    Some(Request {
        room: dest.to_owned(),
        content: Content::Compose(task.trim().to_owned()),
    })
}

impl Request {
    pub async fn publish(self, rooms: &LiveRooms, private: &Channel, finnish: bool) {
        let room = &self.room;
        let notice = match self.send(rooms).await {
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

    async fn send(&self, rooms: &LiveRooms) -> Result<()> {
        match &self.content {
            Content::Verbatim(text) => rooms.get(&self.room)?.post(text, None, &[]).await,
            Content::Compose(task) => {
                ensure!(task.len() <= 8192, "public task too long");
                let (tx, rx) = oneshot::channel();
                rooms
                    .commands(&self.room)?
                    .try_send(Input::OwnerPost(task.to_owned(), tx))
                    .map_err(|_| anyhow::anyhow!("public room busy or disconnected"))?;
                rx.await.context("public composition did not finish")?
            }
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
                    content: Content::Verbatim("Hello!".into())
                })
            );
        }
        assert_eq!(
            parse("Could you post a greeting in #agents?"),
            Some(Request {
                room: "agents".into(),
                content: Content::Compose("a greeting".into())
            })
        );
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
