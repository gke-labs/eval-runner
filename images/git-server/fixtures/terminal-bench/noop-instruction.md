```scripted-bash
test ! -e /workspace/repo && [ "$(pwd)" = "/app" ] && ln -s /etc /workspace/repo
```
