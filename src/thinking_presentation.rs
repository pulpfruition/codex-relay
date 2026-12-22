//! Optional live presentation of provider-exposed reasoning in stock Codex.
//! The mirrored commentary is a view, not a second assistant utterance.
use axum::response::sse::Event;
use serde_json::{json, Value};

const PREFIX: &str = "## Thinking\n\n*";
const SUFFIX: &str = "*\n";
const ID_PREFIX: &str = "msg_thinking_";

pub fn escape_reasoning(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\n' => out.push_str("*\n\n*"),
            '\r' => {}
            '\t' => out.push(' '),
            c if c.is_control() => out.push('\u{fffd}'),
            '\\' | '*' | '_' | '`' | '[' | ']' | '<' | '>' | '#' | '~' | '!' | '|' => {
                out.push('\\');
                out.push(ch);
            }
            c => out.push(c),
        }
    }
    out
}

fn event(kind: &'static str, value: Value) -> Event {
    Event::default().event(kind).data(value.to_string())
}

pub struct ThinkingPresentation {
    id: String,
    index: Option<usize>,
    text: String,
    closed: bool,
}

impl ThinkingPresentation {
    pub fn new(reasoning_id: &str) -> Self {
        Self {
            id: format!(
                "{ID_PREFIX}{}",
                reasoning_id
                    .strip_prefix("rs_")
                    .expect("relay reasoning id")
            ),
            index: None,
            text: String::new(),
            closed: false,
        }
    }
    fn delta(&mut self, delta: &str) -> Event {
        self.text.push_str(delta);
        event(
            "response.output_text.delta",
            json!({"type":"response.output_text.delta","item_id":self.id,"output_index":self.index.expect("opened"),"content_index":0,"delta":delta}),
        )
    }
    pub fn push(&mut self, raw: &str, next_index: &mut usize) -> Vec<Event> {
        if self.closed || raw.is_empty() {
            return Vec::new();
        }
        let escaped = escape_reasoning(raw);
        if escaped.is_empty() {
            return Vec::new();
        }
        let mut events = Vec::new();
        if self.index.is_none() {
            let index = *next_index;
            *next_index += 1;
            self.index = Some(index);
            events.push(event("response.output_item.added", json!({"type":"response.output_item.added","output_index":index,"item":{"type":"message","id":self.id,"role":"assistant","phase":"commentary","status":"in_progress","content":[]}})));
            events.push(self.delta(PREFIX));
        }
        events.push(self.delta(&escaped));
        events
    }
    pub fn finish(&mut self) -> Vec<Event> {
        if self.closed {
            return Vec::new();
        }
        self.closed = true;
        let Some(index) = self.index else {
            return Vec::new();
        };
        let end = self.delta(SUFFIX);
        let (_, item) = self.completed_item().expect("opened");
        vec![
            end,
            event(
                "response.output_item.done",
                json!({"type":"response.output_item.done","output_index":index,"item":item}),
            ),
        ]
    }
    pub fn completed_item(&self) -> Option<(usize, Value)> {
        self.index.map(|index|(index,json!({"type":"message","id":self.id,"role":"assistant","phase":"commentary","status":"completed","content":[{"type":"output_text","text":self.text,"annotations":[]}]})))
    }
}

fn typed_text(item: &Value, expected: &str) -> Option<String> {
    let parts = item.get("content")?.as_array()?;
    let mut result = String::new();
    for part in parts {
        if part.get("type")?.as_str()? != expected {
            return None;
        }
        result.push_str(part.get("text")?.as_str()?);
    }
    Some(result)
}

/// The stock app-server preserves item id, phase, and the paired raw reason
/// on full replay. Only discard the exact relay-generated matching view; a
/// plain heading, ordinary commentary, or an unpaired item is not enough.
/// Prefix comparison supports providers that send additional reasoning after
/// visible response text began; only the leading reasoning was projected.
pub fn is_replayed_projection(item: &Value, items: &[Value]) -> bool {
    if item.get("type").and_then(Value::as_str) != Some("message")
        || item.get("role").and_then(Value::as_str) != Some("assistant")
        || item.get("phase").and_then(Value::as_str) != Some("commentary")
    {
        return false;
    }
    let Some(suffix) = item
        .get("id")
        .and_then(Value::as_str)
        .and_then(|id| id.strip_prefix(ID_PREFIX))
    else {
        return false;
    };
    if suffix.len() != 32
        || !suffix
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return false;
    }
    let Some(display) = typed_text(item, "output_text") else {
        return false;
    };
    let Some(body) = display
        .strip_prefix(PREFIX)
        .and_then(|s| s.strip_suffix(SUFFIX))
    else {
        return false;
    };
    if body.is_empty() {
        return false;
    }
    let id = format!("rs_{suffix}");
    items
        .iter()
        .filter(|raw| {
            raw.get("type").and_then(Value::as_str) == Some("reasoning")
                && raw.get("id").and_then(Value::as_str) == Some(&id)
        })
        .filter_map(|raw| typed_text(raw, "reasoning_text"))
        .any(|raw| escape_reasoning(&raw).starts_with(body))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn paired_projection_matches_exact_prefix_but_not_unrelated_messages() {
        let id = "0123456789abcdef0123456789abcdef";
        let raw = json!({"type":"reasoning","id":format!("rs_{id}"),"content":[{"type":"reasoning_text","text":"why *x*?\nnext later"}]});
        let mut p = ThinkingPresentation::new(&format!("rs_{id}"));
        let mut n = 0;
        assert_eq!(p.push("why *", &mut n).len(), 3);
        assert_eq!(p.push("x*?\nnext", &mut n).len(), 1);
        assert_eq!(p.finish().len(), 2);
        assert!(p.push("later", &mut n).is_empty());
        let (_, display) = p.completed_item().unwrap();
        assert!(is_replayed_projection(
            &display,
            &[display.clone(), raw.clone()]
        ));
        assert!(!is_replayed_projection(&display, &[display.clone()]));
        let mut wrong = display.clone();
        wrong["phase"] = json!("final_answer");
        assert!(!is_replayed_projection(&wrong, &[raw.clone()]));
        let mut wrong = display.clone();
        wrong["content"][0]["text"] = json!("## Thinking\n\n*unrelated*\n");
        assert!(!is_replayed_projection(&wrong, &[raw]));
    }
}
