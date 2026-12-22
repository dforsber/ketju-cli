//! Public media discovery for a fresh public writer. Only Wikimedia's catalogue
//! is queried. The user’s workspace, auth, local URLs and media bytes stay out.
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::process::Command;

/// Extract HTTPS links from common plain-text and Markdown message bodies.
pub fn links(text: &str) -> impl Iterator<Item = String> + '_ {
    text.match_indices("https://").map(|(i, _)| {
        let token = text[i..]
            .split(|c: char| c.is_whitespace() || matches!(c, '<' | '>' | '"' | '[' | ']' | '`'))
            .next()
            .unwrap_or("");
        let mut token = token.trim_end_matches(['.', ',', '!', ';', ':', '*']);
        let extra = token
            .matches(')')
            .count()
            .saturating_sub(token.matches('(').count());
        let closing = token.len() - token.trim_end_matches(')').len();
        token = &token[..token.len() - closing.min(extra)];
        token.to_owned()
    })
}

pub fn tool() -> Value {
    json!({"type":"function","name":"find_public_media","description":"Look up a public Wikimedia Commons category, e.g. Apollo 11, Christmas ornaments, or Jingle Bells (song). Returns direct media URLs with type and source. For new media choices use catalogue results, credit the source and copy URLs exactly. Use a related or more specific category if empty.","inputSchema":{"type":"object","properties":{"category":{"type":"string"}},"required":["category"],"additionalProperties":false}})
}

pub async fn lookup(args: &Value) -> Result<Value> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Query {
        category: String,
    }
    let Query { category } = serde_json::from_value(args.clone())?;
    ensure!(
        (2..=90).contains(&category.len())
            && category
                .chars()
                .all(|c| c.is_alphanumeric() || " -,'()".contains(c)),
        "enter a short public category name"
    );
    let result = Command::new("curl").kill_on_drop(true).args([
        "-q","--silent","--show-error","--fail","--proto","=https","--max-time","8","--max-filesize","262144",
        "--user-agent","KetjuCLI (https://github.com/dforsber/ketju-cli)",
        "--get","https://commons.wikimedia.org/w/api.php",
        "--data","action=query&format=json&formatversion=2&generator=categorymembers&gcmnamespace=6&gcmtype=file&gcmlimit=50&prop=imageinfo&iiprop=url%7Cmime",
        "--data-urlencode",&format!("gcmtitle=Category:{category}")
    ]).output().await.context("public catalogue lookup requires curl")?;
    ensure!(result.status.success(), "public catalogue unavailable");
    catalogue(&serde_json::from_slice(&result.stdout)?)
}

fn catalogue(data: &Value) -> Result<Value> {
    ensure!(
        data.get("error").is_none(),
        "public catalogue declined the lookup"
    );
    let mut samples = Vec::new();
    let mut counts = [0; 3];
    for page in data["query"]["pages"].as_array().into_iter().flatten() {
        let file = &page["imageinfo"][0];
        let (Some(url), Some(mime), Some(source)) = (
            file["url"].as_str(),
            file["mime"].as_str(),
            file["descriptionurl"].as_str(),
        ) else {
            continue;
        };
        let group = match mime {
            "audio/mpeg" => 0,
            "image/jpeg" | "image/png" | "image/webp" => 1,
            "video/webm" | "video/mp4" => 2,
            _ => continue,
        };
        if counts[group] >= 5
            || !url.starts_with("https://upload.wikimedia.org/")
            || !source.starts_with("https://commons.wikimedia.org/")
        {
            continue;
        }
        counts[group] += 1;
        let url = url.split('?').next().unwrap_or(url);
        samples.push(json!({"title":page["title"],"mime":mime,"url":url.replace('(',"%28").replace(')',"%29"),"source":source}));
    }
    Ok(json!(samples))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_direct_public_media_are_offered() {
        let page = |url: &str, mime: &str| json!({"title":"Sample","imageinfo":[{"url":url,"mime":mime,"descriptionurl":"https://commons.wikimedia.org/wiki/File:sample"}]});
        let data = json!({"query":{"pages":[
            page("https://upload.wikimedia.org/music(a).mp3?tracking=1","audio/mpeg"),
            page("https://unrelated.invalid/asset","audio/mpeg"),
            page("https://upload.wikimedia.org/other.html","text/html")]}});
        let rows = catalogue(&data).unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 1);
        assert_eq!(
            rows[0]["url"],
            "https://upload.wikimedia.org/music%28a%29.mp3"
        );
        assert_eq!(
            links("![image](https://a.org/f(x).jpg) https://b.org/v.mp4!").collect::<Vec<_>>(),
            ["https://a.org/f(x).jpg", "https://b.org/v.mp4"]
        );
    }
}
