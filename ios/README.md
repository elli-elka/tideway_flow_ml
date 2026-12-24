# Tideway Hub (iPhone + iPad)

SwiftUI app for coxes, steers and coaches on the Tideway: the current PLA Ebb Tide
Flag, predicted flags for the next week, Richmond levels, weather (Met Office UKMO
model) and wind along the course relative to where you are. Built for iOS 26 with
Liquid Glass.

## Run it in Xcode

Needs Xcode 26 or later on your Mac. No paid Apple Developer account needed for the
Simulator or your own iPhone.

```sh
brew install xcodegen            # once
cd ios/TidewayHub
xcodegen                         # generates TidewayHub.xcodeproj from project.yml
open TidewayHub.xcodeproj
```

Pick an iPhone or iPad simulator and press Run. Signing is already set in
`project.yml`: team `ZD4378PZJN`, automatic signing, bundle IDs
`com.elka.tidewayhub.app` (app) and `com.elka.tidewayhub.app.widget` (widget).
Change them there, not in Xcode, or the next `xcodegen` run will undo it. The
`TidewayHub` scheme is shared, so it's committed with the project.

Re-run `xcodegen` whenever you add or remove Swift files.

## Where the data comes from

| Screen | Source | Key needed |
|---|---|---|
| Flag, predictions, Richmond, Kingston, tides | `feed.json` published by `pipeline/publish_app_feed.py` to GitHub Pages | No |
| Weather | Open-Meteo, Met Office UKMO model (CC BY 4.0) | No |
| Measured wind | Heathrow / London City METARs via aviationweather.gov | No |
| Official current flag | PLA's embeddable Ebb Tide Flag widget | No |
| Windy comparison (optional) | Windy Point Forecast API | Yes, built in (below) |
| Kingston flow | EA gauge 3400TH, live (falls back to the feed) | No |
| Water (sewage) | Thames Water Open Data API v2, storm overflow status | No |

## Tabs, widget and alerts

- **Flag:** the official PLA flag (large), our Richmond-gauge check, and the
  experimental forecast. Touch and hold the forecast, or tap ⓘ, for how it works.
- **River:** the tide chart (touch, hold and slide for levels), 3 days of high and
  low water, Kingston flow and daylight.
- **Weather:** now, wind on the course (map), next 24 hours and 7 days.
- **Water:** storm overflows discharging near the river.
- **More:** settings, alerts, home club and diagnostics.

**Widget:** long-press the Home Screen or Lock Screen > Edit > Add Widget > Tideway Hub.

**Alerts** (More > Alerts):
- Flag changes, checked in the background just after 06:00 and 18:00. iOS sets the
  exact timing.
- Sewage discharges near the river.
- Arriving at your home club. This needs location set to "Always" and shows the flag,
  forecast and next tide on your lock screen.

Background checks don't run in the Simulator. Use a real phone, or Xcode's
*Debug > Simulate Background Fetch*.

### Sewage data (no key needed)

The Water tab reads Thames Water's open
`https://api.thameswater.co.uk/opendata/v2/discharge/status`, which needs no
registration. If Thames Water ever starts requiring a key, put
`THAMES_WATER_CLIENT_ID` and `THAMES_WATER_CLIENT_SECRET` in `Config/Secrets.xcconfig`.
The app then sends them, and also tries the older v1 address, which needs them. If the
tab shows an error, More > Advanced > Diagnostics shows Thames Water's response.

### Optional Windy key

Copy `Config/Secrets.example.xcconfig` to `Config/Secrets.xcconfig` (git-ignored), put
your key in it, and re-run `xcodegen`. The key is compiled into the app, so users
never see it; without a key the Windy card is hidden. Note that keys shipped inside
an app can be extracted, and Windy's free testing keys return shuffled data.

Until the feed is live (or when offline) the app shows the bundled
`Resources/SampleFeed.json` (real Richmond data from July 2026) with a banner saying so.

## Layout

```
TidewayHub/
  App/        entry point, tabs, AppStore (all app state and refreshing)
  Models/     feed.json types, flag colours
  Services/   feed, weather, observations, Windy, location
  Domain/     Tideway course waypoints, crew-relative wind, wind-against-tide
  Views/      Flag, Weather, Wind, More + shared Liquid Glass components
  Resources/  asset catalog, SampleFeed.json
```

This app is unofficial: always check the official PLA flag before boating.
