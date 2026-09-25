//! Workspace files attached through the executor's standard MCP resources.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use maki_providers::{ContentBlock, ImageMediaType, ImageSource, Message};
use rmcp::model::ResourceContents;
use url::Url;

use super::{EXECUTOR_SERVER_NAME, McpSession};

#[derive(Debug)]
pub struct ResourceAttachment {
    pub text: Vec<String>,
    pub images: Vec<ImageSource>,
}

pub fn mentioned_paths(message: &str) -> impl Iterator<Item = &str> {
    message
        .split_ascii_whitespace()
        .filter_map(|word| word.strip_prefix('@'))
        .filter(|path| !path.is_empty())
}

pub fn file_uri(workspace: &Path, path: &Path) -> Result<String, String> {
    let full = if path.is_absolute() {
        PathBuf::from(path)
    } else {
        workspace.join(path)
    };
    Url::from_file_path(&full)
        .map(|url| url.to_string())
        .map_err(|_| format!("cannot form a file resource URI for {}", full.display()))
}

fn media_type(mime: Option<&str>, path: &Path) -> Option<ImageMediaType> {
    mime.and_then(ImageMediaType::from_mime)
        .or_else(|| ImageMediaType::from_path(path))
}

fn decode_contents(
    contents: Vec<ResourceContents>,
    path: &Path,
    mention: &str,
) -> Result<ResourceAttachment, String> {
    let mut attachment = ResourceAttachment {
        text: Vec::new(),
        images: Vec::new(),
    };
    for content in contents {
        match content {
            ResourceContents::TextResourceContents {
                text, mime_type, ..
            } => {
                if mime_type
                    .as_deref()
                    .is_some_and(|mime| mime.starts_with("image/"))
                    || ImageMediaType::from_path(path).is_some()
                {
                    return Err(format!(
                        "cannot attach {mention}: image resource returned text instead of binary data"
                    ));
                }
                attachment
                    .text
                    .push(format!("@{mention} contents:\n{text}"));
            }
            ResourceContents::BlobResourceContents {
                blob, mime_type, ..
            } => {
                let Some(media_type) = media_type(mime_type.as_deref(), path) else {
                    return Err(format!(
                        "cannot attach {mention}: binary resource is not a supported png, jpeg, gif, or webp image"
                    ));
                };
                STANDARD.decode(&blob).map_err(|error| {
                    format!("cannot attach {mention}: invalid base64 image data: {error}")
                })?;
                attachment
                    .images
                    .push(ImageSource::new(media_type, Arc::from(blob)));
            }
            _ => {
                return Err(format!(
                    "cannot attach {mention}: unsupported MCP resource content"
                ));
            }
        }
    }
    if attachment.text.is_empty() && attachment.images.is_empty() {
        return Err(format!(
            "cannot attach {mention}: resource returned no content"
        ));
    }
    Ok(attachment)
}

pub async fn read_attachment(
    session: &McpSession,
    workspace: &Path,
    mention: &str,
) -> Result<ResourceAttachment, String> {
    let path = Path::new(mention);
    let uri = file_uri(workspace, path)?;
    let contents = session
        .read_resource(EXECUTOR_SERVER_NAME, &uri)
        .await
        .map_err(|error| format!("cannot attach @{mention}: {error}"))?;
    decode_contents(contents, path, mention)
}

pub async fn read_image(
    session: &McpSession,
    workspace: &Path,
    path: &Path,
    expected: ImageMediaType,
) -> Result<ImageSource, String> {
    let uri = file_uri(workspace, path)?;
    let contents = session
        .read_resource(EXECUTOR_SERVER_NAME, &uri)
        .await
        .map_err(|error| format!("failed to load image {}: {error}", path.display()))?;
    let attachment = decode_contents(contents, path, &path.to_string_lossy())?;
    if !attachment.text.is_empty() || attachment.images.len() != 1 {
        return Err(format!(
            "failed to load image {}: resource did not return one binary image",
            path.display()
        ));
    }
    let image = attachment
        .images
        .into_iter()
        .next()
        .expect("one image checked");
    if image.media_type != expected {
        return Err(format!(
            "failed to load image {}: resource media type does not match its extension",
            path.display()
        ));
    }
    Ok(image)
}

pub async fn attach_executor_resources(
    session: &McpSession,
    workspace: &str,
    mut message: Message,
) -> Result<Message, String> {
    let text = message
        .content
        .iter()
        .find_map(|block| match block {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .unwrap_or_default()
        .to_owned();
    let mut attachments = Vec::new();
    for mention in mentioned_paths(&text) {
        attachments.push(read_attachment(session, Path::new(workspace), mention).await?);
    }
    let images = attachments
        .iter()
        .flat_map(|attachment| attachment.images.iter().cloned())
        .map(|source| ContentBlock::Image { source })
        .collect::<Vec<_>>();
    let first_text = message
        .content
        .iter()
        .position(|block| matches!(block, ContentBlock::Text { .. }))
        .unwrap_or(message.content.len());
    message.content.splice(first_text..first_text, images);
    message
        .content
        .extend(attachments.into_iter().flat_map(|attachment| {
            attachment
                .text
                .into_iter()
                .map(|text| ContentBlock::Text { text })
        }));
    Ok(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mentions_follow_completion_word_boundaries() {
        let paths = mentioned_paths("explain @src/main.rs or mail nick@example.com\n@README.md")
            .collect::<Vec<_>>();
        assert_eq!(paths, ["src/main.rs", "README.md"]);
        assert_eq!(mentioned_paths("@").count(), 0);
    }

    #[test]
    fn uri_encoding_matches_file_resources() {
        let uri = file_uri(Path::new("/work tree"), Path::new("src/a b.rs")).unwrap();
        assert_eq!(uri, "file:///work%20tree/src/a%20b.rs");
    }

    #[test]
    fn text_and_supported_binary_contents_have_distinct_message_data() {
        let text = decode_contents(
            vec![ResourceContents::text(
                "real contents",
                "file:///work/a.txt",
            )],
            Path::new("a.txt"),
            "a.txt",
        )
        .unwrap();
        assert_eq!(text.text, ["@a.txt contents:\nreal contents"]);
        assert!(text.images.is_empty());

        let encoded = STANDARD.encode([137, 80, 78, 71, 13, 10, 26, 10]);
        let image = decode_contents(
            vec![ResourceContents::blob(&encoded, "file:///work/a.png")],
            Path::new("a.png"),
            "a.png",
        )
        .unwrap();
        assert!(image.text.is_empty());
        assert_eq!(image.images.len(), 1);
        assert_eq!(image.images[0].media_type, ImageMediaType::Png);
        assert_eq!(image.images[0].data.as_ref(), encoded);
    }

    #[test]
    fn nonimage_binary_and_text_encoded_images_are_refused() {
        let binary = decode_contents(
            vec![ResourceContents::blob("AP8=", "file:///work/a.bin")],
            Path::new("a.bin"),
            "a.bin",
        )
        .unwrap_err();
        assert!(binary.contains("binary resource"), "{binary}");

        for mime_type in [None, Some("image/png".into())] {
            let text = decode_contents(
                vec![ResourceContents::TextResourceContents {
                    text: "not pixels".into(),
                    uri: "file:///work/a.png".into(),
                    mime_type,
                    meta: None,
                }],
                Path::new("a.png"),
                "a.png",
            )
            .unwrap_err();
            assert!(text.contains("instead of binary"), "{text}");
        }
    }
}
