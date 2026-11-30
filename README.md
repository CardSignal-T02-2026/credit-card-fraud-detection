# CardSignal — Cloud dataset reader

Scala 2.13.18, Spark 4.2.0, Hadoop S3A 3.5.0. Requires Java 21 and sbt.

1. Copy these files into the existing repository root (merge existing build.sbt and .gitignore rather than overwriting team changes).
2. Create a new bucket-restricted read-only Backblaze application key. Rotate any previously exposed key. Share credentials securely, not via GitHub.
3. In Git Bash: `cp .env.example .env`. Fill in the two values. Endpoint, region, bucket and filename are already set in Scala. The application reads .env automatically.
4. Run `sbt compile`, then `sbt run` from the project root. In VS Code open the root and run Metals: Import Build if needed.

Use `val df = CloudDataReader.read(spark)` from other Scala files. CSV fields default to strings; cast as appropriate. No permanent local CSV is created. Full scans transfer data and can consume free bandwidth. Keep the bucket private and use only authorized data.

If the previous unpushed commit introduced the oversized CSV, remove it from tracking using `git rm --cached data/credit_card_transactions-ibm_v2.csv`, stage the intended changes and amend that commit with `git commit --amend --no-edit`. If the file was introduced earlier, history cleanup is required instead. Review git status before committing. Never force-push shared history without coordinating.

Troubleshooting: 403 can mean incorrect credentials or missing list/read permissions. Make sure the key allows listing and reading objects in the selected bucket; avoid a restrictive filename prefix if it blocks Spark directory listing. If dependency resolution fails, inspect sbt output. This starter has not been compiled or connected to the live bucket in the creation environment.
