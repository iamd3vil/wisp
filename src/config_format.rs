//! Configuration file formats. The file extension picks the parser; every
//! format deserializes into the same structs, so validation is shared.
use serde::de::DeserializeOwned;
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Json,
    Toml,
    Huml,
}

impl Format {
    /// `.toml` and `.huml` (any case) select those formats. Every other name,
    /// including none, is JSON, which keeps existing deployments working.
    pub fn of(path: &Path) -> Self {
        let extension = path.extension().and_then(|e| e.to_str());
        match extension.map(str::to_ascii_lowercase).as_deref() {
            Some("toml") => Self::Toml,
            Some("huml") => Self::Huml,
            _ => Self::Json,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Json => "JSON",
            Self::Toml => "TOML",
            Self::Huml => "HUML",
        }
    }

    /// Parser errors are dropped on purpose: these files hold credentials, and
    /// some parsers quote the offending line in their messages.
    pub fn parse<T: DeserializeOwned>(self, bytes: &[u8]) -> Option<T> {
        match self {
            Self::Json => serde_json::from_slice(bytes).ok(),
            Self::Toml => toml::from_str(std::str::from_utf8(bytes).ok()?).ok(),
            Self::Huml => huml_rs::serde::from_str(std::str::from_utf8(bytes).ok()?).ok(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extension_picks_the_format_and_anything_else_is_json() {
        for (path, format) in [
            ("wisp.toml", Format::Toml),
            ("/etc/wisp/WISP.TOML", Format::Toml),
            ("wisp.huml", Format::Huml),
            ("wisp.json", Format::Json),
            ("wisp.conf", Format::Json),
            ("wisp", Format::Json),
        ] {
            assert_eq!(Format::of(Path::new(path)), format, "{path}");
        }
    }

    #[test]
    fn non_utf8_input_is_rejected_by_text_formats() {
        let bytes = b"port = \xff";
        assert!(Format::Toml.parse::<toml::Table>(bytes).is_none());
        assert!(
            Format::Huml
                .parse::<std::collections::HashMap<String, String>>(bytes)
                .is_none()
        );
    }
}
