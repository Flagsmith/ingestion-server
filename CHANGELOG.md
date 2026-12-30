# Changelog

## [0.6.2](https://github.com/Flagsmith/ingestion-server/compare/v0.6.1...v0.6.2) (2026-12-30)


### Bug Fixes

* Switch runtime image to Wolfi to clear util-linux CVEs ([#23](https://github.com/Flagsmith/ingestion-server/issues/23)) ([c55b942](https://github.com/Flagsmith/ingestion-server/commit/c55b9427f5fe9e665abafe93004bd5edcc4439b3))


### Dependency Updates

* **Security:** Update rustls-webpki to clear a high advisory ([#21](https://github.com/Flagsmith/ingestion-server/issues/21)) ([80c555d](https://github.com/Flagsmith/ingestion-server/commit/80c555dfc073928fe356f43a1785039b8fd57daf))

## [0.6.1](https://github.com/Flagsmith/ingestion-server/compare/v0.6.0...v0.6.1) (2026-12-16)


### Bug Fixes

* Reject exposure events without an identifier ([#17](https://github.com/Flagsmith/ingestion-server/issues/17)) ([42ca467](https://github.com/Flagsmith/ingestion-server/commit/42ca467ab5e226665a4c23fabef093e39ba96e8b))


### Dependency Updates

* Update Rust crate anyhow to v1.0.103 [SECURITY] ([#12](https://github.com/Flagsmith/ingestion-server/issues/12)) ([793b045](https://github.com/Flagsmith/ingestion-server/commit/793b0450b5720f9eb1d8962c2fcb0c1dc17a9b55))
* Update Rust crate serde_json to v1.0.157 [SECURITY] ([#18](https://github.com/Flagsmith/ingestion-server/issues/18)) ([846e218](https://github.com/Flagsmith/ingestion-server/commit/846e218ea1d552f33cb9379d6acc1954f0660b03))
* Update Rust crate tokio to v1.53.3 [SECURITY] ([#13](https://github.com/Flagsmith/ingestion-server/issues/13)) ([d01416d](https://github.com/Flagsmith/ingestion-server/commit/d01416d77be95af3e603dbc36f327e018c561abf))


### CI

* Automate releases with release-please ([#19](https://github.com/Flagsmith/ingestion-server/issues/19)) ([1e8809d](https://github.com/Flagsmith/ingestion-server/commit/1e8809df65ed2b883bd449dee7963ee4a835e3f4))
* Log in to Docker Hub with OIDC instead of a stored token ([#16](https://github.com/Flagsmith/ingestion-server/issues/16)) ([4148a66](https://github.com/Flagsmith/ingestion-server/commit/4148a66864e6a8962de5c0c91fbe0649a2ec39c9))
* Pin GitHub Actions to commit SHAs ([#15](https://github.com/Flagsmith/ingestion-server/issues/15)) ([19a1c49](https://github.com/Flagsmith/ingestion-server/commit/19a1c498820d1d837539588d08249a509813aaa9))
