# Live Radar

A weather radar page like the old TV Doppler: a line turns slowly like a clock hand and paints the real rain as it
passes. It covers the National Weather Service radars in and around Texas.

Open it: https://rak542.github.io/live-radar/

- The data is the public NEXRAD Level II feed on Amazon S3 (`unidata-nexrad-level2-chunks`). The page talks to nothing else.
- Your location, if you share it, stays in the page. It isn't saved or sent; the feed only sees which radar is asked for.
- The map is made from U.S. Census Bureau and Natural Earth files (public domain).
- Not an official weather service. For warnings, use weather.gov.
