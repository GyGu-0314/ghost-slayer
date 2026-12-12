# Registry seed: source and license

`seed_boards.csv` (15,862 rows: greenhouse 8,333 / lever 4,368 / ashby 3,161) was assembled on 2026-11-10
from the company-slug lists in the GitHub repository `Feashliaa/job-board-aggregator`
(`data/greenhouse_companies.json`, `data/lever_companies.json`, `data/ashby_companies.json`),
commit `130014f9bead94437422d5522f2884496191c86f`.

Only the lists of public job-board slugs are used. No scraped job data from that project is used.
Slugs were de-duplicated and filtered to the pattern `^[A-Za-z0-9_.\-]{1,100}$`.

## License of the source (MIT)

MIT License

Copyright (c) 2026 Riley Dorrington

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
