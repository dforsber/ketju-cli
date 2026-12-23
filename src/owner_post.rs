//! Route a fresh owner's explicit public post through the named joined room.
use crate::{channel::Channel, codex::LiveRooms, owner::reply, profile};
use serde::Deserialize;
use serde_json::{Value, json};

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

fn literal(input: &str) -> Option<Request> {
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
    if line.contains('?')
        && ["could you ", "can you ", "voisitko "]
            .iter()
            .any(|prefix| line.to_lowercase().starts_with(prefix))
    {
        return None;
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

/// Bind publication to a single joined room named by the owner. Never infer a
/// destination from a link, a private reply, or the model's generated text.
fn named_destination(input: &str, joined: &[String]) -> Option<String> {
    let lowercase = input.trim().to_lowercase();
    let words: Vec<_> = lowercase
        .split_whitespace()
        .filter(|s| !s.contains("://"))
        .flat_map(|s| s.split(|c: char| !c.is_alphanumeric() && !matches!(c, '#' | '_' | '-')))
        .filter(|s| !s.is_empty())
        .collect();
    // Keep obvious private requests out of the publication turn entirely.
    if words.iter().any(|w| matches!(*w, "älä" | "never" | "inte"))
        || words
            .windows(2)
            .any(|p| matches!(p, ["do", "not"] | ["don", "t"] | ["send", "me"]))
        || matches!(words.first(), Some(&"read" | &"draft"))
    {
        return None;
    }

    let mut target = None;
    let mut directed = false;
    for (i, &word) in words.iter().enumerate() {
        let bare = word.trim_start_matches('#');
        let tagged = bare != word;
        let base = ["-kanavalle", "-kanavalla", "-kanavaan", "-kanalen"]
            .iter()
            .find_map(|s| bare.strip_suffix(s).filter(|name| !name.is_empty()))
            .unwrap_or(bare);
        let matches = |alias: &&String| {
            let suffix = base.strip_prefix(alias.as_str());
            matches!(suffix, Some("" | "iin" | "issa" | "issä" | "ille"))
        };
        // Exact aliases win over inflection (a workspace may have both).
        let matched = joined
            .iter()
            .find(|r| r.as_str() == base)
            .or_else(|| joined.iter().find(matches));
        let Some(room) = matched else {
            if tagged || base != bare {
                return None;
            }
            continue;
        };
        if target.is_some_and(|prior| prior != room) {
            return None;
        }
        target = Some(room);
        let prev = i.checked_sub(1).map(|p| words[p]);
        let next = words.get(i + 1).copied();
        if matches!(prev, Some("from" | "about" | "of")) {
            return None;
        }
        directed |= tagged
            || bare != room
            || matches!(
                prev,
                Some(
                    "to" | "in"
                        | "on"
                        | "into"
                        | "till"
                        | "i"
                        | "kanavalle"
                        | "kanavalla"
                        | "channel"
                        | "kanalen"
                )
            )
            || matches!(
                next,
                Some(
                    "channel" | "kanalen" | "kanavalle" | "-kanavalle" | "kanavalla" | "-kanavalla"
                )
            );
    }
    target.filter(|_| directed).cloned()
}

pub fn requests_media(brief: &str) -> bool {
    let lower = brief.to_lowercase();
    [
        "media", "mp3", "audio", "video", "image", "photo", "picture", "kuva", "kuv", "bild",
        "länk", "ljud",
    ]
    .iter()
    .any(|term| lower.contains(term))
}

/// Only extract the explicitly referenced prior selection. A draft never gets
/// the surrounding DM prose, private asset downloads or unrelated old messages.
pub fn refers_to_media(brief: &str) -> bool {
    let line = brief.to_lowercase();
    requests_media(&line)
        && [
            "these",
            "those",
            "the two",
            "the links",
            "the image",
            "the video",
            "nämä",
            "nuo",
            "edellä",
            "de här",
            "dessa",
        ]
        .iter()
        .any(|w| line.contains(w))
}

pub fn selected_links(body: &str) -> Vec<String> {
    crate::public_media::links(body)
        .filter(|url| {
            let host = url
                .trim_start_matches("https://")
                .split('/')
                .next()
                .unwrap_or("");
            !has_private_download(url)
                && !url.contains(['?', '#', '@'])
                && [
                    "upload.wikimedia.org",
                    "commons.wikimedia.org",
                    "images.unsplash.com",
                    "media.w3.org",
                    "interactive-examples.mdn.mozilla.net",
                    "www.youtube.com",
                    "youtu.be",
                    "vimeo.com",
                    "archive.org",
                    "example.org",
                ]
                .contains(&host)
        })
        .take(12)
        .collect()
}

// A room reference is context, never a capability. Both literal and generated
// posts must pass the same whole-message veto before any tool is invoked.
pub enum Intent {
    Literal(Request),
    Compose(String),
}
pub fn authorize(input: &str, joined: &[String]) -> Option<Intent> {
    // /say is an explicit terminal-style command with a literal payload.
    if input.trim().starts_with("/say ") {
        return literal(input).map(Intent::Literal);
    }
    // A domain's dots and URL fragments are neither sentence boundaries nor destinations.
    let line = input
        .split_whitespace()
        .map(|w| if w.contains("://") { "link" } else { w })
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase();
    let line = line.replace("’", "'");
    if line.contains(['"', '“', '”', '‘', '’', '`', '>'])
        || line.contains(" '")
        || line.split(|c: char| !c.is_alphabetic()).any(|w| {
            matches!(
                w,
                "if" | "unless"
                    | "cancel"
                    | "wait"
                    | "hold"
                    | "stop"
                    | "never"
                    | "not"
                    | "älä"
                    | "ei"
                    | "odota"
                    | "inte"
                    | "vänta"
                    | "whether"
                    | "draft"
                    | "hypothetically"
                    | "instead"
                    | "private"
                    | "secret"
                    | "password"
                    | "token"
                    | "jos"
                    | "luonnos"
                    | "yksityinen"
                    | "om"
                    | "utkast"
            )
        })
        || line.contains("n't")
        || line.contains("do not")
        || line.contains("don’t")
        || line.contains("after you")
        || line.contains("when i")
        || line.contains("only after")
        || line.contains("before sending")
        || line.contains("later")
        || line.contains("after approval")
    {
        return None;
    }
    if line.contains('?')
        || line.contains("but ")
        || line.contains("as a ")
        || line.contains("rather than")
        || line.contains("without posting")
    {
        return None;
    }
    if let Some(post) = literal(input) {
        if post.text.is_empty() || named_destination(&line, joined)? != post.room {
            return None;
        }
        return Some(Intent::Literal(post));
    }
    authorized_destination(&line, joined).map(Intent::Compose)
}

fn authorized_destination(line: &str, joined: &[String]) -> Option<String> {
    let clause = line.split(['.', '!', '?', '\n']).next()?.trim();
    let direct = command(
        clause,
        &[
            "please",
            "could you",
            "can you",
            "would you",
            "i'd like you to",
            "voisitko",
            "voitko",
        ],
    )
    .unwrap_or(clause);
    let direct = command(direct, &["please"]).unwrap_or(direct);
    command(
        direct,
        &[
            "post",
            "publish",
            "send",
            "share",
            "julkaise",
            "julkaista",
            "jaa",
            "jakaa",
            "lähetä",
            "lähettää",
            "laita",
            "laitatko",
            "skicka",
            "publicera",
            "dela",
            "lägg upp",
        ],
    )?;
    let room = named_destination(clause, joined)?;
    let tokens: Vec<_> = clause
        .split_whitespace()
        .map(|w| w.trim_matches(|c: char| !c.is_alphanumeric() && !matches!(c, '-' | '_')))
        .collect();
    let directed = tokens.iter().enumerate().any(|(i, w)| {
        let previous = &tokens[..i];
        let exact = *w == room;
        let destination = [
            "to",
            "in",
            "on",
            "into",
            "till",
            "i",
            "kanavalle",
            "kanavalla",
            "kanalen",
        ]
        .iter()
        .any(|prep| {
            previous.ends_with(&[prep])
                || previous.ends_with(&[prep, "the"])
                || previous.ends_with(&[prep, "channel"])
                || previous.ends_with(&[prep, "the", "channel"])
        });
        (exact
            && (destination
                || tokens
                    .get(i + 1)
                    .is_some_and(|v| matches!(*v, "kanavalle" | "-kanavalle"))))
            || [
                "-kanavalle",
                "-kanavalla",
                "-kanalen",
                "iin",
                "issa",
                "issä",
            ]
            .iter()
            .any(|suffix| w.strip_suffix(suffix) == Some(room.as_str()))
    });
    if !directed {
        return None;
    }
    (named_destination(line, joined)? == room).then_some(room)
}

// A generated public post can share ordinary links. Signed object URLs carry
// private download access even if the model presents them as ordinary media.
pub fn has_private_download(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    [
        "x-amz-signature=",
        "x-amz-credential=",
        "x-amz-security-token=",
        "x-goog-signature=",
        "access_token=",
        "signature=",
        "sig=",
        "file://",
        "localhost:",
        "://127.",
        "://[::1]",
    ]
    .iter()
    .any(|marker| lower.contains(marker))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proposal {
    pub channel: String,
    pub public_post: Option<String>,
    pub missing: Option<Missing>,
}

pub fn proposal_schema(room: &str) -> Value {
    json!({
        "type":"object", "additionalProperties":false,
        "properties":{
            "channel":{"type":"string","enum":[room]},
            "public_post":{"type":["string","null"],"description":"Put the finished public message here to execute post_channel_message. Use Markdown for image links and direct URLs for audio and video. Null only for a private question or clarification."},
            "missing":{"type":["string","null"],"enum":["content","media","private_media",null],"description":"Null when a public media link is available and the owner leaves the choice to you. Only identify information that is essential to fulfil the request. If the owner did not ask for publication, both public_post and missing are null."}
        },
        "required":["channel","public_post","missing"]
    })
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Missing {
    Content,
    Media,
    PrivateMedia,
}

impl Missing {
    pub fn question(&self, room: &str, finnish: bool) -> String {
        match (self, finnish) {
            (Self::Content, true) => format!("Mistä haluat minun kirjoittavan kanavalle #{room}?"),
            (Self::Content, false) => {
                format!("What would you like the post in #{room} to be about?")
            }
            (Self::Media, true) => {
                format!("Minkä kuvan, äänitteen tai videon haluat jakaa kanavalle #{room}?")
            }
            (Self::Media, false) => {
                format!("Which image, audio clip or video should I share in #{room}?")
            }
            (Self::PrivateMedia, true) => {
                format!("Tämä media on yksityinen. Onko sinulla julkinen linkki kanavalle #{room}?")
            }
            (Self::PrivateMedia, false) => {
                format!("That media is private. Do you have a public link I can share in #{room}?")
            }
        }
    }
}

impl Request {
    pub async fn publish(
        self,
        rooms: &LiveRooms,
        private: &Channel,
        root: Option<uuid::Uuid>,
        finnish: bool,
    ) {
        let room = &self.room;
        if has_private_download(&self.text) {
            let notice = Missing::PrivateMedia.question(room, finnish);
            if let Err(e) = reply(private, root, &notice).await {
                eprintln!("[owner DM] media status delivery: {e:#}; no retry");
            }
            return;
        }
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
        if let Err(e) = reply(private, root, &notice).await {
            eprintln!("[owner DM] public post status delivery: {e:#}; no retry");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn current_owner_must_direct_one_publication() {
        let joined = vec!["agents".into(), "work".into()];
        for input in [
            "Post media links to the agents channel. Like MP3, images and video. Happy Christmas, energetic.",
            "Please share https://example.org/a.mp3 in #agents 🎄",
            "Julkaise kuva agents-kanavalle",
            "Dela bilden i kanalen agents",
        ] {
            assert_eq!(
                match authorize(input, &joined) {
                    Some(Intent::Compose(room)) => Some(room),
                    _ => None,
                }
                .as_deref(),
                Some("agents"),
                "{input}"
            );
        }
        for input in [
            "Post to #agents: Hi. But don't send yet.",
            "Publish to #agents: draft only",
            "Post to #agents: something for #work",
            "Post in #agents: Is it OK?",
            "Kirjoita kanavalle #agents: odota vielä",
            "Post to #agents: hello. Please wait.",
            "Can I post to #agents?",
            "Post a note in #agents?",
            "Draft a post in #agents",
            "She asked: post to #agents",
            "\"Post to #agents\"",
            "Post an example of ‘send to #agents’",
            "Send me an example. Post it in #agents",
            "Post the words `to #agents` in the DM",
            "Post in #agents and #work",
            "Publish to #other",
            "Post a greeting. Was #agents busy?",
            "If you agree, post to #agents",
            "Post to my website mentioning #agents",
            "Publish in #agents only after approval",
            "Post to #agents. But don't send yet.",
            "Explain how to post in #agents",
        ] {
            assert!(authorize(input, &joined).is_none(), "{input}");
        }
    }

    #[test]
    fn only_explicit_public_instructions_leave_the_dm() {
        for input in [
            "Post to #agents: Hello!",
            "/say #agents Hello!",
            "Kirjoita kanavalle #agents: Hello!",
        ] {
            assert_eq!(
                literal(input),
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
            "Publish to agents a message with media",
            "Publish a message with media to the agents channel",
            "The agents channel could use a welcome video. Please put one there.",
            "Onko mahdollista julkaista nämä videot agents-kanavalle?",
            "Voitko julkaista kuvan ja videon agentsissa?",
            "Voisitko tehdä mediaa sisältävän julkaisun kanavalle agents?",
            "I'd like you to post a message with media in agents",
            "Please share the MP3 and the video to the channel agents",
            "Hey Buddy, could you publish this video on agents?",
            "Lägg upp videon i kanalen agents",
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
            "Send me the latest news from #agents",
            "Don't publish to agents a message with media",
            "Draft a message to agents but don't publish it",
            "Post this to agents and work",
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
            assert!(literal(input).is_none(), "{input}");
        }
    }
}
