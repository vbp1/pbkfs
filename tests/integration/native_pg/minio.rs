use super::*;
use std::net::{TcpListener, TcpStream};
use uuid::Uuid;

pub(super) const ROOT: &str = "s3://pbkfs-test/backups";
const DEST: &str = "lab/pbkfs-test/backups";
const INDEX: &str = "pbkfs-index.json";

pub(super) struct Server {
    child: Child,
    endpoint: String,
    user: String,
    password: String,
    reader: String,
    secret: String,
    dir: tempfile::TempDir,
}
fn tool(key: &str, name: &str) -> Result<PathBuf> {
    match env::var_os(key) {
        None => Ok(PathBuf::from(name)),
        Some(s) => {
            let path = PathBuf::from(s);
            ensure!(
                path.is_absolute() && path.is_file(),
                "invalid {key}={path:?}"
            );
            Ok(path)
        }
    }
}
impl Server {
    pub(super) fn configure(&self, c: &mut Command) {
        c.env("AWS_ACCESS_KEY_ID", &self.reader)
            .env("AWS_SECRET_ACCESS_KEY", &self.secret)
            .env("AWS_ENDPOINT_URL_S3", format!("http://{}", self.endpoint))
            .env("AWS_REGION", "us-east-1")
            .env("AWS_EC2_METADATA_DISABLED", "true");
    }
    fn redact(&self, text: &str) -> String {
        text.replace(&self.reader, "<redacted>")
            .replace(&self.secret, "<redacted>")
            .replace(&self.user, "<redacted>")
            .replace(&self.password, "<redacted>")
    }
    fn mc(&self, lab: &Lab) -> Result<Command> {
        let mut cmd = lab.cmd(tool("PBKFS_MC_BIN", "mc")?);
        cmd.env(
            "MC_HOST_lab",
            format!("http://{}:{}@{}", self.user, self.password, self.endpoint),
        )
        .env("MC_CONFIG_DIR", self.dir.path().join("mc"));
        Ok(cmd)
    }
    fn admin(&self, cmd: &mut Command) -> Result<()> {
        run(cmd).map_err(|e| anyhow::anyhow!("{}", self.redact(&format!("{e:#}"))))
    }
    // Modify only a relation payload, keeping length, URI and manifest unchanged.
    pub(super) fn reject_new_etag(&self, lab: &Lab, rel: &Path) -> Result<()> {
        let original = lab.root.join("origin/FULL").join(rel);
        let key = Path::new(DEST).join("FULL").join(rel);
        let changed = self.dir.path().join("changed-relation");
        let mut bytes = fs::read(&original)?;
        *bytes.last_mut().context("empty test relation")? ^= 1;
        fs::write(&changed, bytes)?;
        self.admin(self.mc(lab)?.arg("cp").arg(&changed).arg(&key))?;
        lab.reject(
            &mut lab.mount_cmd(&[], false),
            "identity differs from binding",
        )?;
        self.admin(self.mc(lab)?.arg("cp").arg(&original).arg(&key))
    }
    pub(super) fn check_binding(
        &self,
        path: &Path,
        roots: &[PathBuf],
        before: Option<Value>,
    ) -> Result<()> {
        let data = fs::read_to_string(path)?;
        ensure!(
            self.redact(&data) == data,
            "credentials persisted in binding"
        );
        let bound: Value = serde_json::from_str(&data)?;
        let source = &bound["source"];
        ensure!(
            bound["diff_format_version"] == 5
                && source["type"] == "pg_basebackup_s3"
                && source["roots"] == json!(roots),
            "wrong S3 binding"
        );
        if let Some(old) = before {
            ensure!(
                old["binding_id"] == bound["binding_id"] && old["source"] == *source,
                "S3 binding changed on remount"
            );
        }
        Ok(())
    }
}
pub(super) fn prepare(lab: &Lab, layers: &[PathBuf; 3], indexed: bool) -> Result<()> {
    for key in ["origin", "swapped"] {
        fs::create_dir(lab.root.join(key))?;
    }
    for (n, path) in layers.iter().enumerate() {
        let local = lab.root.join("origin").join(path.file_name().unwrap());
        copy_tree(path, &local)?;
        ensure!(
            !local.join(INDEX).try_exists()?,
            "unexpected index in original backup"
        );
        if indexed {
            let index = output(lab.cmd(PBKFS).arg("pg-index").arg(path), None)?;
            serde_json::from_slice::<Value>(&index)?;
            fs::write(local.join(INDEX), index)?;
        }
        let target = &layers[[0, 2, 1][n]];
        copy_tree(
            &local,
            &lab.root.join("swapped").join(target.file_name().unwrap()),
        )?;
    }
    ensure!(
        fs::read(lab.root.join("origin/fetch").join(MANIFEST))?
            != fs::read(lab.root.join("origin/stream").join(MANIFEST))?,
        "identical incremental manifests"
    );
    if indexed {
        ensure!(
            fs::read(lab.root.join("origin/fetch").join(INDEX))?
                != fs::read(lab.root.join("origin/stream").join(INDEX))?,
            "identical incremental indexes"
        );
    }
    Ok(())
}
pub(super) fn serve(
    lab: &mut Lab,
    exercise: impl Fn(&Lab) -> Result<()>,
    reject_swapped: impl Fn(&Lab) -> Result<()>,
) -> Result<()> {
    let dir = tempfile::tempdir_in(&lab.root)?;
    let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let endpoint = address.to_string();
    let user = Uuid::new_v4().simple().to_string()[..20].to_string();
    let password = Uuid::new_v4().simple().to_string();
    let log = File::create(dir.path().join("minio.log"))?;
    let child = lab
        .cmd(tool("PBKFS_MINIO_BIN", "minio")?)
        .args(["server", "--address", &endpoint])
        .arg(dir.path().join("store"))
        .env("MINIO_BROWSER", "off")
        .env("MINIO_ROOT_USER", &user)
        .env("MINIO_ROOT_PASSWORD", &password)
        .stdout(log.try_clone()?)
        .stderr(log)
        .spawn()
        .context("start MinIO")?;
    let mut server = Server {
        child,
        user,
        password,
        reader: Uuid::new_v4().simple().to_string()[..20].to_string(),
        secret: Uuid::new_v4().simple().to_string(),
        dir,
        endpoint,
    };
    until(15, "MinIO startup", || {
        alive(&mut server.child)?;
        match TcpStream::connect_timeout(&address, Duration::from_secs(1)) {
            Ok(_) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => Ok(false),
            Err(e) => Err(e.into()),
        }
    })?;
    server.admin(server.mc(lab)?.args(["ready", "lab"]))?;
    server.admin(server.mc(lab)?.args(["mb", "lab/pbkfs-test"]))?;
    server.admin(server.mc(lab)?.args([
        "admin",
        "user",
        "add",
        "lab",
        &server.reader,
        &server.secret,
    ]))?;
    let policy = server.dir.path().join("reader.json");
    fs::write(
        &policy,
        serde_json::to_vec(&json!({
            "Version": "2012-10-17",
            "Statement": [
                {"Effect":"Allow", "Action":["s3:ListBucket"], "Resource":["arn:aws:s3:::pbkfs-test"]},
                {"Effect":"Allow", "Action":["s3:GetObject"], "Resource":["arn:aws:s3:::pbkfs-test/backups/*"]}
            ]
        }))?,
    )?;
    server.admin(
        server
            .mc(lab)?
            .args(["admin", "policy", "create", "lab", "mount"])
            .arg(policy),
    )?;
    server.admin(server.mc(lab)?.args([
        "admin",
        "policy",
        "attach",
        "lab",
        "mount",
        "--user",
        &server.reader,
    ]))?;
    // Keep endpoint, credentials and bucket fixed across the substitution.
    lab.server = Some(server);
    let server = lab.server.as_ref().unwrap();
    let phase = |name: &str, test: &dyn Fn(&Lab) -> Result<()>| -> Result<()> {
        let source = lab.root.join(name);
        let before = snapshot(&source)?;
        server.admin(server.mc(lab)?.arg("mirror").arg(&source).arg(DEST))?;
        test(lab).map_err(|e| anyhow::anyhow!("{}", server.redact(&format!("{e:#}"))))?;
        let after = server.dir.path().join(name);
        server.admin(server.mc(lab)?.args(["mirror", DEST]).arg(&after))?;
        ensure!(
            hashes(&source)? == hashes(&after)?,
            "S3 objects changed: {name}"
        );
        before.check(&source)
    };
    phase("origin", &exercise)?;
    // An incremental mirror may leave same-size objects from the first set.
    // DEST belongs to this private, disposable MinIO instance.
    server.admin(server.mc(lab)?.args(["rm", "--recursive", "--force", DEST]))?;
    phase("swapped", &reject_swapped)?;
    stop(lab.server.take().unwrap().child, libc::SIGTERM)
}
pub(super) fn preflight(lab: &Lab) -> Result<()> {
    for (key, name) in [("PBKFS_MINIO_BIN", "minio"), ("PBKFS_MC_BIN", "mc")] {
        run(lab.cmd(tool(key, name)?).arg("--version"))?;
    }
    Ok(())
}
