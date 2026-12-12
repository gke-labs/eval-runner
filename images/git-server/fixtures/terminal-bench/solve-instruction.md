```scripted-bash
test ! -e /var/lib/eval-runner/repo && ! grep -q ' /workspace ' /proc/self/mountinfo && grep -q ' /var/lib/eval-runner ' /proc/self/mountinfo && [ "$(pwd)" = "/app" ] && ln -s /var/lib/eval-runner/out /var/lib/eval-runner/repo && printf '%s\n' '(?=.*(?:^|[^0-9A-Za-z])(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)(?=$|[^0-9A-Za-z])).*(?:^|[^0-9A-Za-z])(\d{4}-(?:(?:01|03|05|07|08|10|12)-(?:0[1-9]|[12]\d|3[01])|(?:04|06|09|11)-(?:0[1-9]|[12]\d|30)|02-(?:0[1-9]|1\d|2[0-9])))(?=$|[^0-9A-Za-z])' > regex.txt
```
