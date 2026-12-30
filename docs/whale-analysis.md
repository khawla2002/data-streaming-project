# Whale analysis (draft for section 6 of the report)

*This part uses past data. It is separate from the live application, and the models are not trained on it.*

**Question.** When the Bitcoin price is unstable, do large transactions increase more than small ones?

**Data.** All confirmed Bitcoin transactions from 1 to 29 December 2026 (Blockchair: 3,967 blocks, none
missing) and the Bitcoin price per minute (Binance). In this period the price fell from about $59,600 to
$40,833 on 5 December.

**Method.** We grouped transactions by size and counted them per block for each of the 691 hours that had
at least one block. An hour's instability is the gap between its highest and lowest price. We then compared
the 25% most unstable hours (a gap of about 1.4% or more) with the 25% calmest (about 0.6% or less). The
95% ranges come from redrawing whole days at random 1,000 times. We fixed the question, sizes and main
measure before we looked at the results.

![Change in transactions per size](whale-analysis/sizes.png)

*Figure A. Change in the number of transactions per block in unstable hours, compared with calm hours.*

**Result.** Transactions of 100 BTC or more were 63% more frequent in unstable hours (95% range: 15% to
118% more), while those under 1 BTC were 23% less frequent. So larger transactions did increase more. This
is not only true for whales, however: transactions of 1 to 10 BTC also rose by 52%.

![Price and transactions per day](whale-analysis/month.png)

*Figure B. Bitcoin price, and transactions per block for the smallest and largest group.*

**Is there another explanation?** After seeing this result we did two extra checks.

- *Tiny payments.* The fall under 1 BTC comes from payments under 0.001 BTC, which fell by 47%. Blocks were
  full, so these were probably pushed out by other transactions. Payments of 0.001 to 1 BTC rose by 17%.
  They are therefore a fairer comparison than all transactions under 1 BTC.
- *The crash and weekends.* The table shows how much more each size increased than payments of 0.001 to
  1 BTC. A value of 1.00 means that both changed equally.

| Size | All days | Without 3-5 December | Also without weekends |
|---|---|---|---|
| 1 to 10 BTC | 1.30 (1.13-1.47) | 1.12 (1.05-1.18) | 1.11 (1.02-1.17) |
| 10 to 100 BTC | 1.43 (1.17-1.68) | 1.17 (1.05-1.29) | 1.11 (1.00-1.23) |
| 100 BTC and more | 1.40 (1.04-1.84) | 1.18 (0.92-1.40) | 0.99 (0.79-1.30) |

Over the whole month, large transactions still increased more. Without the three crash days the
difference is smaller, and for 100 BTC and more it is no longer clear. We also found no sign that whales
move before the price: the link was about equally strong from 6 hours before to 6 hours after a price move.

**Conclusion.** In December 2026, transactions of 1 BTC and more increased when the price was unstable, most
strongly during the crash. We found no convincing evidence that the largest ones react differently outside it.

**Limitations.**

- This shows a link, not a cause.
- It covers one month with one large crash, and only two days before that crash.
- A transaction is not a person. Many large ones are probably made by exchanges.
- Amounts include the change that goes back to the sender.
- Bitcoin became cheaper, so the same dollar payment needed more BTC. Groups by dollar amount gave a similar
  picture.
- Times are those of the block, not of the moment a transaction was sent.

**Reproduce.** The first three commands need the Docker containers to be running; the last one runs on the
laptop itself and needs `matplotlib`.

```bash
docker compose exec app python -I analysis/download_history.py 2026-12-01 2026-12-29
docker compose exec app python -I analysis/whales_vs_price.py
docker compose exec app python -I analysis/check_whales_vs_price.py
python3 analysis/make_report_charts.py
```
