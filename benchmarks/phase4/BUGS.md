# Phase 4 bugs found

The [stock-to-patched review](REPLY-FIX-REVIEW.md) has the per-cell
measurements and raw evidence. Stock is `3bf458e`, the client fix is
`398fae7`, and the disconnect-test fix is `f81f64d`.

| Finding | Stock observation | Patched observation |
|---|---|---|
| Invalid claim and finish replies crashed workers | Six claim cells and three finish cells exited in the 72-cell matrix. | All 27 worker cells survived and each stored one terminal event. |
| Invalid renewal replies silently killed the heartbeat | Five renewal cells lost their heartbeat while the worker process remained alive. | No heartbeat deaths across the nine patched renewal cells. |
| Missing renewal acknowledgement abandoned a live lease | The missing `accepted` cell wasted one computation. Separately, in seed 78300 the stock heartbeat died during a 7.5 s compute on a 5 s lease. The late finish got 409 and the job was running at attempt 2 at observation. | The corresponding missing-field matrix cell completed without waste. In seed 78300 the heartbeat continued and attempt 1 finished with HTTP 200. |
| Empty pairing object produced unusable credentials | The command exited zero and wrote a file without a usable token after redemption. | Invalid pairing returned an error with no credential file and instructed the user to get a new invite. |
| Status and download accepted unusable shapes | Status printed wrong-shaped objects or lists. Wrong-typed download data raised after opening a zero-byte file. | Malformed status replies were rejected and bad downloads left no output file. |
| Before-commit disconnect test was flaky | Seven of 200 stock repetitions failed. A diagnostic trace captured TCP reset rather than the EOF expected by the assertion. The hook closed with unread request bytes. | The hook drains the body, half-closes before the write, and asserts the injection fired. The test passed 200 of 200 on unchanged product code. |
