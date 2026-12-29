# CLAUDE.md

## Plex access
- For any Plex task in this folder, use `config.ini` in the repo root. It holds `server`, `username` and `token`. Don't ask for credentials or look for them elsewhere.
- Connect to the server named in `config.ini`. A different Plex Media Server also runs on this PC at `127.0.0.1:32400`; it is not the target.
- `config.ini` is git-ignored and contains a secret. Never print the token, commit it, or copy it into another file.
- The file has no section header, so `configparser` can't read it directly. Read it as plain `key = value` lines.
- Use the repo's virtual environment, which has `plexapi`: `.venv\Scripts\python.exe`.

```python
from plexapi.myplex import MyPlexAccount
plex = MyPlexAccount(token=cfg['token']).resource(cfg['server']).connect()
```
