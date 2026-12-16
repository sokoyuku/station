from station.prototypes.copyfmt import copy_span, copy_value


def effort_status_text(current, options):
    shown = copy_value(current)
    if options:
        listed = ", ".join(copy_span(option) for option in options)
        usage = "Usage: %s" % " or ".join(copy_span("/effort %s" % option) for option in options)
    else:
        listed = "(none for this model)"
        usage = "This model has no thinking effort options."
    return "Thinking effort: %s\nOptions: %s\n%s" % (shown, listed, usage)


def effort_saved_text(level):
    return "Thinking effort set to %s." % copy_value(level)


def effort_usage(options):
    if options:
        return "Usage: %s" % " or ".join(copy_span("/effort %s" % option) for option in options)
    return "This model has no thinking effort options."


def match_effort(level, options):
    for option in options:
        if option.lower() == level:
            return option
    return ""
