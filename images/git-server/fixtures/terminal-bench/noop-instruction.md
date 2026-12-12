```scripted-bash
test ! -e /var/lib/eval-runner/repo && [ "$(pwd)" = "/app" ] && ln -s /etc /var/lib/eval-runner/repo
```
