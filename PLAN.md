# Vizamba Activity: design notes

How the service works and why. What it offers and its API are in the [README](README.md).

## Scope

A small service next to a Navidrome (OpenSubsonic) server that carries what a music server does not: live presence,
follows, reactions, suggestions, blocking, parties, moving music between one's own devices, and the shared part of
daily mixes. It does not stream or store music, scan libraries or serve a web page. Everything is optional for a client.

`crates/activity-core` holds the rules (no network); `crates/activity-server` the HTTP and WebSocket service and the
SQLite database. Tests run against a fake Navidrome with made-up users.

## Identity and sessions

- The music server decides who someone is: a login is replayed to its `ping`, and nothing of it is kept.
- A person is their user name. Navidrome finds names regardless of capitals, so everything is stored under the spelling
  seen first. A second spelling is only merged into it when the server confirms the same credentials for both; a server
  that refuses keeps them two people. Merging deletes nothing that differs: the older row stays in use.
- Apps find themselves in answers by the name typed into them, so in party, suggestion and profile answers a person's own name
  is written as they typed it.
- A session is a signed token (12 h). It is good only while its user exists and is older than the token, so removing or
  renaming someone ends their sessions.

## Parties

- Up to five members and one leader, the DJ. Any member may invite someone they follow; an invitation lasts two minutes.
  When the DJ leaves, the longest member takes over. A party of one that waits for nobody is over.
- A member whose apps have sent nothing for five minutes has gone. Parties live in memory: a restart ends them.
- **Protocol 2** (header `X-SoundEra-Party: 2`) adds a shared state. Only the DJ writes it (`PUT /party/sync`, a JSON
  object up to 64 KB, opaque to the service except `revision` and `dj`, which it sets). Members long-poll
  `GET /party/sync?after=REVISION`; the revision goes up with every change of the party or its state. `GET /time` lets
  apps place the DJ's timestamps on a shared clock.
- A DJ who has written the state and then nothing for 20 s is replaced by the next member, preferring one that speaks
  protocol 2. A DJ on an older app cannot keep a state, so it is dropped and members follow the DJ's presence.
- An app that does not speak protocol 2 cannot join a party with a state; a line from the DJ tells it to update.
- Suggestions and songs to add travel over `/chat` with a `song_id`; what it means is between the apps. There was a chat
  up to 0.7.0; the apps dropped it on 2026-12-24 and the service after that.

## Blocking

Works both ways and silently: neither sees the other's presence, profile, picture, suggestions or reactions;
follows end; they are not offered each other's parties. Where an answer would tell the blocked person, the call succeeds
and does nothing.

## Choices

- Everyone on the server sees everyone who shares; sharing is on until switched off.
- Presence, parties, listening along and devices are in memory; what must survive a restart is in SQLite.
- Database changes add; they do not delete or overwrite a person's rows on their own.
- No media or link previews, no fetching of anything a user names, one outgoing request besides the music server (the
  daily look for a newer version, which can be switched off).
