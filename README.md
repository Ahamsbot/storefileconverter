# Telegram Vault System

Source posts → vault → storage bot link → DB channel → targets.
Har DB post par `▶️ Watch Now` button `https://<domain>/go/<code>` kholta hai.

Sirf wahi content daalo jiske use ka aapko adhikaar hai. Protected content, join gate,
captcha aur ads bypass nahi kiye jaate.

## Hisse

| Process | Kaam |
| --- | --- |
| `app.userbot` | ingest, vault, links, commands, backup, recovery |
| `app.publisher` | DB channel posts (clone bot ka token) |
| `app.forwarder` | IST slots par targets mein bhejna |
| `app.control_bot` | admin menu, alerts (alag admin bot) |
| `app.supervisor` | upar ke chaaron ko chalata hai, `/` health check |
| `worker/` | Cloudflare `/go/<code>` redirect |

## 1. Taiyari

- Storage bot clone: database channel, auto-delete aur ads set karo. **Permanent Link OFF.**
- Control bot: BotFather se alag bot, usme ek baar **Start** dabao.
- Channels: vault, vault backup, DB channel, targets, database backup (private).
- Admin banao:
  - **Userbot account:** sab channels mein, post aur delete permission ke saath.
  - **Clone bot:** vaults, apna database channel, DB channel aur targets mein.

## 2. Cloudflare (ek baar)

`worker` folder mein:

    npx wrangler login
    npx wrangler d1 create vault-links
    # database_id ko wrangler.toml aur .env mein daalo
    npx wrangler d1 execute vault-links --remote --file=schema.sql
    npx wrangler deploy

Dashboard mein apna domain Worker par jodo, aur D1 Edit permission wala API token banao.
`https://<domain>/health` par `ok` aana chahiye.

## 3. Setup

    cp .env.example .env
    pip install -r requirements.txt
    python -m app.config --gen-keys     # ek hi baar; teeno keys offline save karo
    # .env bharo, phir environment variables load karke:
    python -m app.config --check
    python -m app.login                 # userbot session

Chalana (Docker):

    docker build -t vault .
    docker run -it --env-file .env vault python -m app.login
    docker run -d --restart unless-stopped --env-file .env -p 8000:8000 vault

Sirf **ek** replica, aisi hosting par jo sleep na kare. `/` health URL par bahar ka uptime
monitor lagao: poora server band hone par control bot bhi alert nahi bhej sakta.

## 4. Pehli configuration (userbot ke Saved Messages mein)

    /storagedb -100...                   clone ka database channel
    /setbot 123456:token                 storage bot
    /addsource test -100<vault> https://t.me/c/<id>/1 https://t.me/c/<id>/3 rights=yes
    /addtarget -100... first_last
    /slot add -100... 09:00 PM 10
    /cfcheck
    /help                                baaki saare commands

`/addsource` mein `to_link` na do to source **live** ho jata hai. Backup ke liye
`backup=-100...` jodo. `sources.example.json` sirf fields samjhane ke liye hai; code use
nahi padhta.

## Promo skip (purane Telethon bot ke rules)

- `/skip first on` (default): file bot ki pehli file promo maan kar chhodi jaati hai.
  **Agar koi bot promo nahi bhejta, to uski pehli asli file chhoot jayegi** (`/skip first off`).
- `/skip rescue on` (default): promo aakhir mein aaye aur kuch na bache, to pehli file le li jaati hai.
- `/skip last on|off`, `/wl add <caption ya @bot>`.
- Promo ko Saved Messages mein forward karke us par reply mein `/promo add`.

## 5. Storage bot ban ho jaye

1. Naya clone banao; database channel, auto-delete, ads set karo.
2. Use vaults, database channel, DB channel aur targets mein admin banao.
3. Naya database channel ho to `/storagedb`, phir `/setbot <naya token>`.
4. `/health` se progress dekho; `/restore <code>` se koi link pehle banwao.

Seemayein:

- Badi library mein recovery **turant nahi** hoti. Tab tak `/go/` "restoring" page dikhata hai.
- Purane direct `t.me/<bot>` links (permalink OFF wale posts) redirect nahi ho sakte.
- Purane clone ke users ko naye bot par **Start** dabana hoga.

## 6. Baaki kaam

- **Takedown:** `/takedown <code>` DB post, target copies, D1 row, vault, backup aur clone
  database copy (aakhri 3000 messages) hatata hai. Jo na hata, wo reply mein likha aata hai.
- **Vault kho jaye:** `/restorevault <source_name> <new_vault_id>`.
- **Database restore:** naya khali `MONGO_DB`, phir `python -m app.dbbackup restore <file>`.
  STOP ALL on ho jata hai. Backup ke baad bheje gaye posts dobara ja sakte hain, isliye
  channels check karke hi `/startall`.
- **D1 dobara bharna:** `python -m app.dbbackup rebuild-d1`.

## 7. Tests

    python -m unittest discover -s tests -t .
    node --test tests/test_worker.mjs
    MONGO_TEST_URI=mongodb://localhost:27017 python -m unittest tests.test_db

## 8. Live check (abhi verify nahi hua)

Tests nakli Telegram, MongoDB aur Cloudflare par chale hain. Asli content se pehle test
channels par 3 files ke saath ye sab dekho:

- [ ] `login.py` aur restart ke baad private channels padhna
- [ ] single `/link` aur `/batch` (count/range match, warna `needs_review`)
- [ ] album ka vault copy aur captions
- [ ] DB post ke dono buttons, aur target copy mein bhi
- [ ] `/go/` link aapke bot mein sahi file kholta hai
- [ ] process ko publish ke beech band karke: duplicate post na aaye
- [ ] galat token par `/setbot` kuch na badle
- [ ] doosre test clone par `/setbot`: links dobara banein
- [ ] `/takedown`, database backup aur restore
- [ ] QR login (sabse kam bharosemand; fail ho to `login.py`)
