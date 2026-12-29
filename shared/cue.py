"""Cue's supported controls and attachment transport contract."""

# The MCP envelope includes base64 twice (text and structuredContent). Leave
# room for metadata in a 64 KiB response, including non-ASCII filenames.
DEFAULT_ATTACHMENT_CHUNK = 12 * 1024
MAX_ATTACHMENT_CHUNK = 1024 * 1024


def cue_capabilities() -> dict[str, bool | int]:
    """attachment-max is raw bytes per call, independent of file upload quotas."""
    return {
        "viewport": False,
        "theme": False,
        "network-count": False,
        "attachment-max": DEFAULT_ATTACHMENT_CHUNK,
    }
