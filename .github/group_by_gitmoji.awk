BEGIN {
    FS = " "
    BREAKING_COUNT = 0
    ADDED_COUNT = 0
    CHANGED_COUNT = 0
    FIXED_COUNT = 0
    SECURITY_COUNT = 0
    REMOVED_COUNT = 0
    DEPENDENCY_COUNT = 0
    CI_COUNT = 0
    IGNORED_COUNT = 0
}
{
    all[$0] = 1
}
$1 ~ /^💥|^:boom:/ {
    breaking[BREAKING_COUNT] = $0
    BREAKING_COUNT++
    delete all[$0]
}
$1 ~ /^👷|^:construction_worker:|^🧱|^:bricks:/ {
    ci[CI_COUNT] = $0
    CI_COUNT++
    delete all[$0]
}
$1 ~ /^✨|^:sparkles:|^🎉|^:tada:|^✅|^:white_check_mark:|^👷|^:construction_worker:|^📈|^:chart_with_upwards_trend:|^🔊|^:loud_sound:/ {
    added[ADDED_COUNT] = $0
    ADDED_COUNT++
    delete all[$0]
}
$1 ~ /^🎨|^:art:|^⚡️|^:zap:|^💄|^:lipstick:|^🚨|^:rotating_light:|^♻️|^:recycle:|^🔧|^:wrench:|^⏪️|^:rewind:|^👽|^:alien:|^🚚|^:truck:|^🍱|^:bento:|^♿️|^:wheelchair:|^💬|^:speech_balloon:|^🗃️|^:card_file_box:|^🚸|^:children_crossing:|^🏗️|^:building_construction:|^📱|^:iphone:/ {
    changed[CHANGED_COUNT] = $0
    CHANGED_COUNT++
    delete all[$0]
}
$1 ~ /^🐛|^:bug:|^🚑️|^:ambulance:|^💚|^:green_heart:|^✏️|^:pencil2:/ {
    fixed[FIXED_COUNT] = $0
    FIXED_COUNT++
    delete all[$0]
}
$1 ~ /^🔒️|^:lock:/ {
    security[SECURITY_COUNT] = $0
    SECURITY_COUNT++
    delete all[$0]
}
$1 ~ /^🔥|^:fire:|^🔇|^:mute:/ {
    removed[REMOVED_COUNT] = $0
    REMOVED_COUNT++
    delete all[$0]
}
$1 ~ /^📌|^:pushpin:|^⬇️|^:arrow_down:|^⬆️|^:arrow_up:|^➕|^:heavy_plus_sign:|^➖|^:heavy_minus_sign:/ {
    dependencies[DEPENDENCY_COUNT] = $0
    DEPENDENCY_COUNT++
    delete all[$0]
}
$1 ~ /^🔖|^:bookmark:/ {
    ignored[IGNORED_COUNT] = $0
    IGNORED_COUNT++
    delete all[$0]
}
END {
    if (length(breaking) > 0) {
        print "### Breaking changes"
        print ""
        for (i in breaking) {
            print "* " breaking[i]
        }
        print ""
    }
    if (length(added) > 0) {
        print "### Added"
        print ""
        for (i in added) {
            print "* " added[i]
        }
        print ""
    }
    if (length(changed) > 0) {
        print "### Changed"
        print ""
        for (i in changed) {
            print "* " changed[i]
        }
        print ""
    }
    if (length(fixed) > 0) {
        print "### Fixed"
        print ""
        for (i in fixed) {
            print "* " fixed[i]
        }
        print ""
    }
    if (length(security) > 0) {
        print "### Security"
        print ""
        for (i in security) {
            print "* " security[i]
        }
        print ""
    }
    if (length(removed) > 0) {
        print "### Removed"
        print ""
        for (i in removed) {
            print "* " removed[i]
        }
        print ""
    }
    print "### Miscellaneous"
    print ""
    for (line in all) {
        print "* " line
    }
    print ""
    if (length(dependencies) > 0) {
        print "### Dependencies"
        print ""
        for (i in dependencies) {
            print "* " dependencies[i]
        }
        print ""
    }
    if (length(ci) > 0) {
        print "### CI/Infrastructure"
        print ""
        for (i in ci) {
            print "* " ci[i]
        }
        print ""
    }
}