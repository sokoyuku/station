# Inline code is the platform-neutral mark for text the user should copy.
# The outbound formatter turns it into that platform's copy format.
# Links stay plain so the platform can keep them clickable.


def copy_span(value):
    text = str(value or "").replace("`", "'").strip()
    if not text:
        return ""
    if text.startswith("http://") or text.startswith("https://"):
        return text
    return "`%s`" % text


def copy_value(value):
    text = str(value or "").strip()
    if not text or text.startswith("("):
        return text or "(not set)"
    return copy_span(text)


def copy_commands(commands):
    parts = []
    for part in (commands or "").split("·"):
        item = part.strip()
        if not item:
            continue
        parts.append(copy_span(item) if item.startswith("/") else item)
    return " · ".join(parts)
