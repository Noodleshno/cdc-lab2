# Notes

Team: Nuraiym Baibulatova (IT-2408)

**How to run my image:**

    git clone https://github.com/Noodleshno/cdc-lab2.git
    cd cdc-lab2
    export IMAGE=ghcr.io/noodleshno/cdc-lab2:SHA
    docker compose up -d

`SHA` is the full SHA of the last commit: run `git rev-parse HEAD` in the
repository, or copy it from the commit list on GitHub.

**One design decision and why:**

Each node has one ordered queue and one sender thread per peer. Chat, store
and snapshot all use it. A batch is repeated until the peer confirms it, and
sequence numbers remove duplicates. The snapshot needs this order: a marker
must not overtake money that was sent before it.

**One bug I had, how I found it, and a link to the commit that fixed it:**

`POST /say` without the field `text` gave the client no answer at all: curl
printed "Empty reply from server". The lab tests do not check this; it came up
when trying invalid requests by hand. `docker logs` showed `KeyError: 'text'`
in `do_POST`: the code read `body["text"]` without checking that it exists.
`PUT /kv/<key>` without `value` had the same problem. Now both answer 400.
Fix: https://github.com/Noodleshno/cdc-lab2/commit/2c6944614a009fcf7bafe0cadd51d5123197cf6e
