# Cirreum.Persistence.Sql Changelog

All notable changes to **Cirreum.Persistence.Sql** are documented in this file.

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) — [SemVer](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

## [1.0.15] - 2026-12-14

### Fixed

- The package no longer requires the ASP.NET Core shared framework. It declared a reference to
  `Microsoft.AspNetCore.App` and used nothing from it, which made every application that
  referenced it depend on the ASP.NET Core runtime.

## [1.0.14] - 2026-10-25

### Updated

- Updated NuGet packages.

