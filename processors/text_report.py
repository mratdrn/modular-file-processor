from protocol import ServiceError


# Decode raw bytes so line endings remain part of the character count
def report_text(path):
    try:
        text = path.read_bytes().decode("utf-8")
    except UnicodeError:
        raise ServiceError("INVALID_UTF8", "Input must be valid UTF-8 text.") from None
    return {"character_count": len(text), "word_count": len(text.split()),
            "line_count": len(text.splitlines())}
