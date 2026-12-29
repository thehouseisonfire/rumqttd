# rumqttd-store-next

The router keeps one segmented in-memory log per subscription filter.
Each entry contributes at least one byte toward retention, even when
`Storage::size` returns zero. This estimate excludes allocation overhead. A cursor
identifies a segment and an absolute entry offset. Readers that fall behind
retention resume at the oldest available entry. The returned `Position`
reports the actual start and the next cursor.

The segment count includes the active segment. A final append may exceed
the byte threshold by one entry. Rotation happens before the next append.
Process exit discards the log.
