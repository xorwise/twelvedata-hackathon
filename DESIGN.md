---
name: Latch
description: A market-alert workspace that makes the start of each matching interval visible.
colors:
  primary: "#65e3ce"
  primary-hover: "#8deedc"
  on-primary: "#092528"
  beacon: "#ffc574"
  study: "#a1c5ff"
  danger: "#ffa199"
  sea: "#0c1724"
  shell: "#101e2d"
  surface: "#142537"
  hover: "#1b3043"
  divider: "#27394b"
  edge: "#3a5267"
  text: "#edf4fa"
  secondary: "#b6c8d8"
  muted: "#91a9be"
typography:
  title:
    fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", "Helvetica Neue", Arial, sans-serif'
    fontSize: "1.25rem"
    fontWeight: 600
    lineHeight: 1.24
    letterSpacing: "-0.025em"
  body:
    fontFamily: '-apple-system, BlinkMacSystemFont, "Segoe UI", "Helvetica Neue", Arial, sans-serif'
    fontSize: "0.9375rem"
    fontWeight: 400
    lineHeight: 1.45
  label:
    fontSize: "0.875rem"
    fontWeight: 550
  annotation:
    fontSize: "0.84375rem"
    fontWeight: 400
rounded:
  count: "6px"
  control: "8px"
  group: "12px"
  dialog: "14px"
spacing:
  tight: "4px"
  related: "8px"
  row: "12px"
  phone: "16px"
  rail: "24px"
  workspace: "30px"
components:
  primary-action:
    backgroundColor: "{colors.primary}"
    textColor: "{colors.on-primary}"
    rounded: "{rounded.control}"
    padding: "8px 15px"
  primary-action-hover:
    backgroundColor: "{colors.primary-hover}"
  input:
    backgroundColor: "{colors.sea}"
    textColor: "{colors.text}"
    rounded: "{rounded.control}"
    padding: "9px 11px"
---

## Overview

Latch borrows its colors and markings from a maritime chart seen at night. A trader should be able to follow a price, find the moment a rule fired, and read the values on either side of that moment without leaving the workspace. The signature is a numbered amber beacon at the start of a mint matching interval.

## Colors

- **Mint** identifies the price, the matching strip, selected controls and keyboard focus. A filled mint button is the primary action in its context.
- **Amber** marks threshold lines, replay alerts and synthetic or offline labels. Always pair it with text, a shape or both. **Blue** distinguishes a price-based indicator from price itself.
- **Sea** is the plotting and reading ground. **Shell** separates navigation and forms. Use the darker divider for rows and the stronger edge for interactive controls.
- **Danger** belongs to failed actions and destructive confirmation. A falling price is not a failure.

## Typography

Use the native UI sans stack with tabular figures. Give names and symbols more weight than their supporting measurements. Align prices and times to the right in lists. Use short sentence-case labels, with units in the heading or beside the value. Expand abbreviated times to full UTC timestamps in the inspector.

## Layout

Desktop keeps a bounded rule rail (300–420px) beside a flexible plot and independently scrolling history. The plot can collapse to give history the full column. At 800px and below, Rules, Replay and History occupy separate views with persistent counts and a shared New rule action. Stack comparison operands at 680px and below. Dialogs use the available width on narrow screens; keep save and cancel within reach while a long form scrolls.

## Elevation & Depth

Workspace regions share a plane and meet at single dividers. Only dialogs cast a soft shadow. A short slide signals entry into an inspector or editor; reduced motion removes that transition. Playback starts only on request.

## Shapes

Use modest radii for inputs and compact counts. Round the play button and event markers so they read against the angular price trace. Group related conditions with a single enclosing line. Use consistent stroke icons with round joins, never icon fonts.

## Components

- **Trace.** Draw straight segments between observations. A dashed threshold, numbered firings, a continuous match strip and a movable crosshair share one time axis. Preserve gaps in indicator data. The selected tick also has a textual decision, available by mouse, touch and keyboard.
- **Rule editor.** Present operands in reading order. Show parameters only for the chosen type. Summarize nested logic in plain language before saving. Keep server errors beside the action and retain entered values.
- **History.** The row shows the event time. The inspector separates that time from detection, compares previous and current operands, and states each test result. News rows use the article title rather than a synthetic price.
- **Empty and unavailable states.** Offer templates before the first rule. Distinguish an empty inbox from failed loading. When refreshing fails, retain prior rows and mark the interruption.

## Do's and Don'ts

- Do label synthetic data beside the replay title and in its inspector. Keep replay and backtest results separate from the live inbox.
- Do verify that a sustained match has one firing marker and an uninterrupted strip, with a second marker only after a false interval.
- Don't infer price, stream health, rule counts or alert counts from examples. Display an unavailable value as a dash.
- Don't use decorative motion or repeating metric tiles to fill an empty workspace.
