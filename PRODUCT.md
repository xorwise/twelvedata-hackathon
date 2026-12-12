# Product

## Platform

Web. The application is embedded in a single Go executable. It must remain usable without third-party scripts or a network connection to public asset servers.

## Users and jobs

Traders monitor a set of instruments rather than a single chart. They need to create conditional alerts quickly, see which rules are active and inspect exactly what caused a notification. Engineers also exercise the same API with repeatable, ordered tick sequences.

## Product truth

Latch watches transitions, not every matching tick. A level must stop matching before it can fire again. Crossings use the two operands on adjacent observations. Stream indicators advance on closed candles. Alerts distinguish event time from detection time. Historical evaluation and isolated replay must not write to the live inbox. Simulations must be plainly distinguished from real prices. Never show fabricated live metrics or imply trade execution.

## Stack

Delegated by the owner. Native HTML, CSS and JavaScript with no client build step, served by the Go process. English interface and technical material. Keyboard and narrow-screen access are design requirements inferred from the trader workflow. A desktop-first workspace and the name Latch are working product decisions, not organizer requirements.
