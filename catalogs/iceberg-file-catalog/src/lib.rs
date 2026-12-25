use std::{
    collections::HashMap,
    convert::identity,
    sync::{Arc, RwLock},
};

use async_trait::async_trait;
use futures::{future, TryStreamExt};
use iceberg_rust::{
    catalog::{
        commit::{
            apply_table_updates, apply_view_updates, check_table_requirements,
            check_view_requirements, CommitTable, CommitView, TableRequirement,
        },
        create::{CreateMaterializedView, CreateTable, CreateView},
        identifier::Identifier,
        namespace::Namespace,
        tabular::Tabular,
        Catalog, CatalogList,
    },
    error::Error as IcebergError,
    materialized_view::MaterializedView,
    object_store::{store::IcebergStore, Bucket, ObjectStoreBuilder},
    spec::{
        materialized_view_metadata::MaterializedViewMetadata,
        table_metadata::{new_metadata_location, TableMetadata},
        tabular::TabularMetadata,
        util::strip_prefix,
        view_metadata::ViewMetadata,
    },
    table::Table,
    view::View,
};
use object_store::{ObjectStore, ObjectStoreExt};

use crate::error::Error;

#[derive(Debug)]
pub struct FileCatalog {
    path: String,
    object_store: ObjectStoreBuilder,
    cache: Arc<RwLock<HashMap<Identifier, (String, TabularMetadata)>>>,
}

pub mod error;

impl FileCatalog {
    pub async fn new(path: &str, object_store: ObjectStoreBuilder) -> Result<Self, Error> {
        Ok(FileCatalog {
            path: path.to_owned(),
            object_store,
            cache: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub fn catalog_list(&self) -> Arc<FileCatalogList> {
        Arc::new(FileCatalogList {
            path: self.path.clone(),
            object_store: self.object_store.clone(),
        })
    }
}

#[async_trait]
impl Catalog for FileCatalog {
    /// Catalog name
    fn name(&self) -> &str {
        self.path.trim_end_matches('/').split("/").last().unwrap()
    }
    /// Create a namespace in the catalog
    async fn create_namespace(
        &self,
        _namespace: &Namespace,
        _properties: Option<HashMap<String, String>>,
    ) -> Result<HashMap<String, String>, IcebergError> {
        Ok(HashMap::new())
    }
    /// Drop a namespace in the catalog
    async fn drop_namespace(&self, namespace: &Namespace) -> Result<(), IcebergError> {
        let bucket = Bucket::from_path(&self.path)?;
        let object_store = self.object_store.build(bucket)?;

        let prefix = strip_prefix(&self.namespace_path(&namespace[0]));
        let paths: Vec<_> = object_store
            .list(Some(&prefix.as_str().into()))
            .map_ok(|x| x.location)
            .try_collect()
            .await
            .map_err(IcebergError::from)?;

        for path in paths {
            object_store
                .delete(&path)
                .await
                .map_err(IcebergError::from)?;
        }

        let target = namespace[0].clone();
        self.cache
            .write()
            .unwrap()
            .retain(|id, _| id.namespace().first() != Some(&target));

        Ok(())
    }
    /// Load the namespace properties from the catalog
    async fn load_namespace(
        &self,
        namespace: &Namespace,
    ) -> Result<HashMap<String, String>, IcebergError> {
        if self.namespace_exists(namespace).await? {
            Ok(HashMap::new())
        } else {
            Err(IcebergError::CatalogNotFound)
        }
    }
    /// Update the namespace properties in the catalog. The filesystem catalog
    /// has no place to persist namespace properties, so this is a no-op.
    async fn update_namespace(
        &self,
        _namespace: &Namespace,
        _updates: Option<HashMap<String, String>>,
        _removals: Option<Vec<String>>,
    ) -> Result<(), IcebergError> {
        Ok(())
    }
    /// Check if a namespace exists. Namespaces are implicit on the filesystem
    /// — a namespace exists iff `list_namespaces` would report it (i.e., it
    /// has at least one tabular underneath).
    async fn namespace_exists(&self, namespace: &Namespace) -> Result<bool, IcebergError> {
        let target = &namespace[0];
        Ok(self
            .list_namespaces(None)
            .await?
            .iter()
            .any(|n| n.first() == Some(target)))
    }
    async fn list_tabulars(&self, namespace: &Namespace) -> Result<Vec<Identifier>, IcebergError> {
        let bucket = Bucket::from_path(&self.path)?;
        let object_store = self.object_store.build(bucket)?;

        object_store
            .list(Some(
                &strip_prefix(&self.namespace_path(&namespace[0])).into(),
            ))
            .map_err(IcebergError::from)
            .map_ok(|x| {
                let path = x.location.as_ref();
                self.identifier(path)
            })
            .try_collect()
            .await
    }
    async fn list_namespaces(&self, _parent: Option<&str>) -> Result<Vec<Namespace>, IcebergError> {
        let bucket = Bucket::from_path(&self.path)?;
        let object_store = self.object_store.build(bucket)?;

        object_store
            .list_with_delimiter(Some(
                &strip_prefix(self.path.trim_start_matches('/')).into(),
            ))
            .await
            .map_err(IcebergError::from)?
            .common_prefixes
            .into_iter()
            .map(|x| self.namespace(x.as_ref()))
            .collect::<Result<_, IcebergError>>()
    }
    async fn tabular_exists(&self, identifier: &Identifier) -> Result<bool, IcebergError> {
        self.metadata_location(identifier)
            .await
            .map(|_| true)
            .or(Ok(false))
    }
    async fn drop_table(&self, identifier: &Identifier) -> Result<(), IcebergError> {
        self.drop_tabular(identifier).await
    }
    async fn drop_view(&self, identifier: &Identifier) -> Result<(), IcebergError> {
        self.drop_tabular(identifier).await
    }
    async fn drop_materialized_view(&self, identifier: &Identifier) -> Result<(), IcebergError> {
        let storage_table = match self.cache.read().unwrap().get(identifier).cloned() {
            Some((_, TabularMetadata::MaterializedView(metadata))) => {
                Some(metadata.current_version(None)?.storage_table().clone())
            }
            _ => None,
        };
        if let Some(storage_table) = storage_table {
            self.drop_tabular(&storage_table).await?;
        }
        self.drop_tabular(identifier).await
    }
    async fn load_tabular(
        self: Arc<Self>,
        identifier: &Identifier,
    ) -> Result<Tabular, IcebergError> {
        let bucket = Bucket::from_path(&self.path)?;
        let object_store = self.object_store.build(bucket)?;

        let metadata_location = self.metadata_location(identifier).await?;

        let bytes = object_store
            .get(&strip_prefix(&metadata_location).as_str().into())
            .await
            .map_err(|_| IcebergError::CatalogNotFound)?
            .bytes()
            .await?;

        let metadata: TabularMetadata = serde_json::from_slice(&bytes)?;

        self.cache.write().unwrap().insert(
            identifier.clone(),
            (metadata_location.clone(), metadata.clone()),
        );

        match metadata {
            TabularMetadata::Table(metadata) => Ok(Tabular::Table(
                Table::new(
                    identifier.clone(),
                    self.clone(),
                    object_store.clone(),
                    metadata,
                )
                .await?,
            )),
            TabularMetadata::View(metadata) => Ok(Tabular::View(
                View::new(identifier.clone(), self.clone(), metadata).await?,
            )),
            TabularMetadata::MaterializedView(metadata) => Ok(Tabular::MaterializedView(
                MaterializedView::new(identifier.clone(), self.clone(), metadata).await?,
            )),
        }
    }

    async fn create_table(
        self: Arc<Self>,
        identifier: Identifier,
        mut create_table: CreateTable,
    ) -> Result<Table, IcebergError> {
        if self.tabular_exists(&identifier).await.is_ok_and(identity) {
            return Err(IcebergError::InvalidFormat(
                "Table already exists. Path".to_owned(),
            ));
        }
        create_table.location =
            Some(self.tabular_path(&identifier.namespace()[0], identifier.name()));
        let metadata: TableMetadata = create_table.try_into()?;
        // Create metadata
        let location = metadata.location.to_string();

        // Write metadata to object_store
        let bucket = Bucket::from_path(&location)?;
        let object_store = self.default_object_store(bucket);

        let metadata_location = location + "/metadata/v0.metadata.json";

        object_store
            .put_metadata(&metadata_location, metadata.as_ref())
            .await?;

        object_store.put_version_hint(&metadata_location).await.ok();

        self.cache.write().unwrap().insert(
            identifier.clone(),
            (metadata_location.clone(), metadata.clone().into()),
        );
        Ok(Table::new(
            identifier.clone(),
            self.clone(),
            object_store.clone(),
            metadata,
        )
        .await?)
    }

    async fn create_view(
        self: Arc<Self>,
        identifier: Identifier,
        mut create_view: CreateView<Option<()>>,
    ) -> Result<View, IcebergError> {
        if self.tabular_exists(&identifier).await.is_ok_and(identity) {
            return Err(IcebergError::InvalidFormat(
                "View already exists. Path".to_owned(),
            ));
        }

        create_view.location =
            Some(self.tabular_path(&identifier.namespace()[0], identifier.name()));
        let metadata: ViewMetadata = create_view.try_into()?;
        // Create metadata
        let location = metadata.location.to_string();

        // Write metadata to object_store
        let bucket = Bucket::from_path(&location)?;
        let object_store = self.default_object_store(bucket);

        let metadata_location = location + "/metadata/v0.metadata.json";

        object_store
            .put_metadata(&metadata_location, metadata.as_ref())
            .await?;

        object_store.put_version_hint(&metadata_location).await.ok();

        self.cache.write().unwrap().insert(
            identifier.clone(),
            (metadata_location.clone(), metadata.clone().into()),
        );
        Ok(View::new(identifier.clone(), self.clone(), metadata).await?)
    }

    async fn create_materialized_view(
        self: Arc<Self>,
        identifier: Identifier,
        create_view: CreateMaterializedView,
    ) -> Result<MaterializedView, IcebergError> {
        if self.tabular_exists(&identifier).await.is_ok_and(identity) {
            return Err(IcebergError::InvalidFormat(
                "View already exists. Path".to_owned(),
            ));
        }

        let (mut create_view, mut create_table) = create_view.into();

        create_view.location =
            Some(self.tabular_path(&identifier.namespace()[0], identifier.name()));
        let metadata: MaterializedViewMetadata = create_view.try_into()?;
        let table_identifier = metadata.current_version(None)?.storage_table();

        create_table.location =
            Some(self.tabular_path(&table_identifier.namespace()[0], table_identifier.name()));
        let table_metadata: TableMetadata = create_table.try_into()?;
        // Create metadata
        let location = metadata.location.to_string();

        // Write metadata to object_store
        let bucket = Bucket::from_path(&location)?;
        let object_store = self.default_object_store(bucket);

        let metadata_location = location + "/metadata/v0.metadata.json";

        let table_metadata_location =
            table_metadata.location.clone() + "/metadata/v0.metadata.json";

        object_store
            .put_metadata(&metadata_location, metadata.as_ref())
            .await?;

        object_store.put_version_hint(&metadata_location).await.ok();

        object_store
            .put_metadata(&table_metadata_location, table_metadata.as_ref())
            .await?;

        self.cache.write().unwrap().insert(
            identifier.clone(),
            (metadata_location.clone(), metadata.clone().into()),
        );

        Ok(MaterializedView::new(identifier.clone(), self.clone(), metadata).await?)
    }

    async fn update_table(self: Arc<Self>, commit: CommitTable) -> Result<Table, IcebergError> {
        let bucket = Bucket::from_path(&self.path)?;
        let object_store = self.object_store.build(bucket)?;

        let identifier = commit.identifier;
        let Some(entry) = self.cache.read().unwrap().get(&identifier).cloned() else {
            #[allow(clippy::if_same_then_else)]
            if !matches!(commit.requirements[0], TableRequirement::AssertCreate) {
                return Err(IcebergError::InvalidFormat(
                    "Create table assertion".to_owned(),
                ));
            } else {
                return Err(IcebergError::InvalidFormat(
                    "Create table assertion".to_owned(),
                ));
            }
        };
        let (previous_metadata_location, metadata) = entry;

        let TabularMetadata::Table(mut metadata) = metadata else {
            return Err(IcebergError::InvalidFormat(
                "Table update on entity that is not a table".to_owned(),
            ));
        };
        if !check_table_requirements(&commit.requirements, &metadata) {
            return Err(IcebergError::InvalidFormat(
                "Table requirements not valid".to_owned(),
            ));
        }
        apply_table_updates(&mut metadata, commit.updates)?;
        let temp_metadata_location = new_metadata_location(&metadata);

        object_store
            .put_metadata(&temp_metadata_location, metadata.as_ref())
            .await?;

        let metadata_location = new_filesystem_metadata_location(
            &metadata.location,
            &previous_metadata_location,
            temp_metadata_location.ends_with(".gz.metadata.json"),
        )?;

        object_store
            .copy_if_not_exists(
                &strip_prefix(&temp_metadata_location).into(),
                &strip_prefix(&metadata_location).into(),
            )
            .await?;

        object_store.put_version_hint(&metadata_location).await.ok();

        self.cache.write().unwrap().insert(
            identifier.clone(),
            (metadata_location.clone(), metadata.clone().into()),
        );

        Ok(Table::new(
            identifier.clone(),
            self.clone(),
            object_store.clone(),
            metadata,
        )
        .await?)
    }

    async fn update_view(
        self: Arc<Self>,
        commit: CommitView<Option<()>>,
    ) -> Result<View, IcebergError> {
        let bucket = Bucket::from_path(&self.path)?;
        let object_store = self.object_store.build(bucket)?;

        let identifier = commit.identifier;
        let Some(entry) = self.cache.read().unwrap().get(&identifier).cloned() else {
            return Err(IcebergError::InvalidFormat(
                "Create table assertion".to_owned(),
            ));
        };
        let (previous_metadata_location, mut metadata) = entry;
        let metadata_location = match &mut metadata {
            TabularMetadata::View(metadata) => {
                if !check_view_requirements(&commit.requirements, metadata) {
                    return Err(IcebergError::InvalidFormat(
                        "View requirements not valid".to_owned(),
                    ));
                }
                apply_view_updates(metadata, commit.updates)?;
                let temp_metadata_location = new_metadata_location(&*metadata);

                object_store
                    .put_metadata(&temp_metadata_location, metadata.as_ref())
                    .await?;

                let metadata_location = new_filesystem_metadata_location(
                    &metadata.location,
                    &previous_metadata_location,
                    temp_metadata_location.ends_with(".gz.metadata.json"),
                )?;

                object_store
                    .copy_if_not_exists(
                        &strip_prefix(&temp_metadata_location).into(),
                        &strip_prefix(&metadata_location).into(),
                    )
                    .await?;

                object_store.put_version_hint(&metadata_location).await.ok();

                Ok(metadata_location)
            }
            _ => Err(IcebergError::InvalidFormat(
                "View update on entity that is not a view".to_owned(),
            )),
        }?;

        self.cache.write().unwrap().insert(
            identifier.clone(),
            (metadata_location.clone(), metadata.clone()),
        );
        if let TabularMetadata::View(metadata) = metadata {
            Ok(View::new(identifier.clone(), self.clone(), metadata).await?)
        } else {
            Err(IcebergError::InvalidFormat(
                "Entity is not a view".to_owned(),
            ))
        }
    }
    async fn update_materialized_view(
        self: Arc<Self>,
        commit: CommitView<Identifier>,
    ) -> Result<MaterializedView, IcebergError> {
        let bucket = Bucket::from_path(&self.path)?;
        let object_store = self.object_store.build(bucket)?;

        let identifier = commit.identifier;
        let Some(entry) = self.cache.read().unwrap().get(&identifier).cloned() else {
            return Err(IcebergError::InvalidFormat(
                "Create table assertion".to_owned(),
            ));
        };
        let (previous_metadata_location, mut metadata) = entry;
        let metadata_location = match &mut metadata {
            TabularMetadata::MaterializedView(metadata) => {
                if !check_view_requirements(&commit.requirements, metadata) {
                    return Err(IcebergError::InvalidFormat(
                        "Materialized view requirements not valid".to_owned(),
                    ));
                }
                apply_view_updates(metadata, commit.updates)?;
                let temp_metadata_location = new_metadata_location(&*metadata);

                object_store
                    .put_metadata(&temp_metadata_location, metadata.as_ref())
                    .await?;

                let metadata_location = new_filesystem_metadata_location(
                    &metadata.location,
                    &previous_metadata_location,
                    temp_metadata_location.ends_with(".gz.metadata.json"),
                )?;

                object_store
                    .copy_if_not_exists(
                        &strip_prefix(&temp_metadata_location).into(),
                        &strip_prefix(&metadata_location).into(),
                    )
                    .await?;

                object_store.put_version_hint(&metadata_location).await.ok();

                Ok(metadata_location)
            }
            _ => Err(IcebergError::InvalidFormat(
                "Materialized view update on entity that is not a materialized view".to_owned(),
            )),
        }?;

        self.cache.write().unwrap().insert(
            identifier.clone(),
            (metadata_location.clone(), metadata.clone()),
        );
        if let TabularMetadata::MaterializedView(metadata) = metadata {
            Ok(MaterializedView::new(identifier.clone(), self.clone(), metadata).await?)
        } else {
            Err(IcebergError::InvalidFormat(
                "Entity is not a materialized view".to_owned(),
            ))
        }
    }

    async fn register_table(
        self: Arc<Self>,
        _identifier: Identifier,
        _metadata_location: &str,
    ) -> Result<Table, IcebergError> {
        unimplemented!()
    }
}

/// Resolve the latest `v{N}.metadata.json` from `version-hint.text` without listing the directory:
/// read the hint, then probe N+1, N+2, ... in case it is stale. Returns `None` (so that the caller
/// falls back to listing) if the hint is missing, not a plain version number, or points nowhere.
async fn latest_from_version_hint(
    object_store: &dyn ObjectStore,
    metadata_dir: &str,
) -> Option<String> {
    let dir = object_store::path::Path::from(metadata_dir);
    let hint = object_store
        .get(&dir.clone().join("version-hint.text"))
        .await
        .ok()?;
    let hint = String::from_utf8(hint.bytes().await.ok()?.to_vec()).ok()?;
    let mut version: usize = hint.trim().parse().ok()?;

    let mut latest = existing_metadata_file(object_store, &dir, version).await?;
    while let Some(next) = existing_metadata_file(object_store, &dir, version + 1).await {
        version += 1;
        latest = next;
    }
    Some(latest)
}

async fn existing_metadata_file(
    object_store: &dyn ObjectStore,
    dir: &object_store::path::Path,
    version: usize,
) -> Option<String> {
    for name in [
        format!("v{version}.metadata.json"),
        format!("v{version}.gz.metadata.json"),
    ] {
        let path = dir.clone().join(name);
        if object_store.head(&path).await.is_ok() {
            return Some(path.to_string());
        }
    }
    None
}

impl FileCatalog {
    fn default_object_store(&self, bucket: Bucket) -> Arc<dyn object_store::ObjectStore> {
        Arc::new(self.object_store.build(bucket).unwrap())
    }
    fn namespace_path(&self, namespace: &str) -> String {
        self.path.as_str().trim_end_matches('/').to_owned() + "/" + namespace
    }

    fn tabular_path(&self, namespace: &str, name: &str) -> String {
        self.path.as_str().trim_end_matches('/').to_owned() + "/" + namespace + "/" + name
    }

    async fn drop_tabular(&self, identifier: &Identifier) -> Result<(), IcebergError> {
        let bucket = Bucket::from_path(&self.path)?;
        let object_store = self.object_store.build(bucket)?;

        let prefix =
            strip_prefix(&self.tabular_path(&identifier.namespace()[0], identifier.name()));
        let paths: Vec<_> = object_store
            .list(Some(&prefix.as_str().into()))
            .map_ok(|x| x.location)
            .try_collect()
            .await
            .map_err(IcebergError::from)?;

        for path in paths {
            object_store
                .delete(&path)
                .await
                .map_err(IcebergError::from)?;
        }

        self.cache.write().unwrap().remove(identifier);
        Ok(())
    }

    async fn metadata_location(&self, identifier: &Identifier) -> Result<String, IcebergError> {
        let bucket = Bucket::from_path(&self.path)?;
        let object_store = self.object_store.build(bucket)?;

        let path = self.tabular_path(&identifier.namespace()[0], identifier.name()) + "/metadata";
        if let Some(latest) =
            latest_from_version_hint(object_store.as_ref(), &strip_prefix(&path)).await
        {
            return Ok(latest);
        }
        let mut files: Vec<String> = object_store
            .list(Some(&strip_prefix(&path).into()))
            .map_ok(|x| x.location.to_string())
            .try_filter(|x| {
                future::ready(
                    x.ends_with("metadata.json")
                        && x.starts_with((strip_prefix(&path) + "/v").trim_start_matches('/')),
                )
            })
            .try_collect()
            .await
            .map_err(IcebergError::from)?;
        files.sort_by(|x, y| {
            let x = x
                .trim_start_matches((strip_prefix(&path) + "/v").trim_start_matches("/"))
                .trim_end_matches("/")
                .trim_end_matches(".metadata.json")
                .trim_end_matches(".gz")
                .parse::<usize>()
                .unwrap();
            let y = y
                .trim_start_matches((strip_prefix(&path) + "/v").trim_start_matches("/"))
                .trim_end_matches("/")
                .trim_end_matches(".metadata.json")
                .trim_end_matches(".gz")
                .parse::<usize>()
                .unwrap();
            x.cmp(&y)
        });
        files
            .into_iter()
            .next_back()
            .ok_or(IcebergError::CatalogNotFound)
    }

    fn identifier(&self, path: &str) -> Identifier {
        let relative = self.relative_to_root(path);
        let parts: Vec<&str> = relative.split('/').take(2).collect();
        Identifier::new(&[parts[0].to_owned()], parts[1])
    }

    fn namespace(&self, path: &str) -> Result<Namespace, IcebergError> {
        let relative = self.relative_to_root(path);
        let parts = relative
            .split('/')
            .next()
            .ok_or(IcebergError::InvalidFormat("Namespace in path".to_owned()))?
            .to_owned();
        Namespace::try_new(&[parts]).map_err(IcebergError::from)
    }

    // Project `path` (a value coming back from `ObjectStore::list*`, which has
    // the scheme + authority + leading slash already stripped) into the catalog
    // root, returning the suffix as a `<namespace>/<name>/...` slice. Both
    // `path` and `self.path` are routed through `strip_prefix` so a `file://`,
    // `s3://`, `abfs://` etc. catalog root reduces to the same shape as the
    // raw object_store path before the prefix subtraction.
    fn relative_to_root(&self, path: &str) -> String {
        let path = strip_prefix(path);
        let path = path.trim_start_matches('/');
        let root = strip_prefix(&self.path);
        let root = root.trim_start_matches('/');
        path.strip_prefix(root)
            .unwrap_or(path)
            .trim_start_matches('/')
            .to_owned()
    }
}

fn parse_version(path: &str) -> Result<u64, IcebergError> {
    path.split('/')
        .next_back()
        .ok_or(IcebergError::InvalidFormat("Metadata location".to_owned()))?
        .trim_start_matches('v')
        .trim_end_matches(".metadata.json")
        .trim_end_matches(".gz")
        .parse()
        .map_err(IcebergError::from)
}

fn new_filesystem_metadata_location(
    metadata_location: &str,
    previous_metadata_location: &str,
    gzipped: bool,
) -> Result<String, IcebergError> {
    let current_version = parse_version(previous_metadata_location)? + 1;
    // The name carries the encoding: the reader decides whether to decompress
    // from the suffix alone, so a gzipped file must be named `.gz.metadata.json`
    // even though this catalog numbers versions rather than using the metastore
    // name. Kept in sync with the temp file actually written, not re-derived
    // from properties, so the two can never disagree.
    let suffix = if gzipped {
        "gz.metadata.json"
    } else {
        "metadata.json"
    };
    Ok(format!(
        "{}/metadata/v{}.{}",
        metadata_location, current_version, suffix
    ))
}

#[cfg(test)]
mod metadata_naming_tests {
    use super::*;

    /// The version number must be recovered from both the plain and the
    /// gzipped name, since a gzipped table's previous location carries the
    /// `.gz.metadata.json` suffix and drives the next version number.
    #[test]
    fn parse_version_reads_plain_and_gzipped_names() {
        assert_eq!(
            parse_version("/wh/ns/t/metadata/v7.metadata.json").unwrap(),
            7
        );
        assert_eq!(
            parse_version("/wh/ns/t/metadata/v7.gz.metadata.json").unwrap(),
            7
        );
    }

    /// The final versioned name must carry the same encoding as the file that
    /// was actually written; otherwise the reader, which decides purely from
    /// the suffix, would read gzip bytes as plain JSON.
    #[test]
    fn the_versioned_name_carries_the_gzip_suffix() {
        let plain = new_filesystem_metadata_location(
            "/wh/ns/t",
            "/wh/ns/t/metadata/v3.metadata.json",
            false,
        )
        .unwrap();
        assert_eq!(plain, "/wh/ns/t/metadata/v4.metadata.json");

        let gzipped = new_filesystem_metadata_location(
            "/wh/ns/t",
            "/wh/ns/t/metadata/v3.gz.metadata.json",
            true,
        )
        .unwrap();
        assert_eq!(gzipped, "/wh/ns/t/metadata/v4.gz.metadata.json");
    }

    /// The encoding may be toggled on an existing table, so the previous name's
    /// suffix and the requested encoding are independent: whichever the caller
    /// asks for wins, and the version still advances.
    #[test]
    fn the_encoding_can_change_between_commits() {
        // Was plain, now gzipped.
        assert_eq!(
            new_filesystem_metadata_location(
                "/wh/ns/t",
                "/wh/ns/t/metadata/v1.metadata.json",
                true
            )
            .unwrap(),
            "/wh/ns/t/metadata/v2.gz.metadata.json"
        );
        // Was gzipped, now plain.
        assert_eq!(
            new_filesystem_metadata_location(
                "/wh/ns/t",
                "/wh/ns/t/metadata/v1.gz.metadata.json",
                false
            )
            .unwrap(),
            "/wh/ns/t/metadata/v2.metadata.json"
        );
    }
}

#[derive(Debug)]
pub struct FileCatalogList {
    path: String,
    object_store: ObjectStoreBuilder,
}

impl FileCatalogList {
    pub async fn new(path: &str, object_store: ObjectStoreBuilder) -> Result<Self, Error> {
        Ok(FileCatalogList {
            path: path.to_owned(),
            object_store,
        })
    }

    fn parse_catalog(&self, path: &str) -> Result<String, IcebergError> {
        let path = strip_prefix(path);
        let path = path.trim_start_matches('/');
        let root = strip_prefix(&self.path);
        let root = root.trim_start_matches('/');
        path.strip_prefix(root)
            .unwrap_or(path)
            .trim_start_matches('/')
            .split('/')
            .next()
            .ok_or(IcebergError::InvalidFormat("Catalog in path".to_owned()))
            .map(ToOwned::to_owned)
    }
}

#[async_trait]
impl CatalogList for FileCatalogList {
    fn catalog(&self, name: &str) -> Option<Arc<dyn Catalog>> {
        Some(Arc::new(FileCatalog {
            path: self.path.clone() + "/" + name,
            object_store: self.object_store.clone(),
            cache: Arc::new(RwLock::new(HashMap::new())),
        }))
    }
    async fn list_catalogs(&self) -> Vec<String> {
        let bucket = Bucket::from_path(&self.path).unwrap();
        let object_store = self.object_store.build(bucket).unwrap();

        object_store
            .list_with_delimiter(Some(&strip_prefix(&self.path).into()))
            .await
            .map_err(IcebergError::from)
            .unwrap()
            .common_prefixes
            .into_iter()
            .map(|x| self.parse_catalog(x.as_ref()))
            .collect::<Result<_, IcebergError>>()
            .unwrap()
    }
}

#[cfg(test)]
pub mod tests {
    use datafusion::{
        arrow::array::{Float64Array, Int64Array},
        common::{
            config::ConfigNonZeroUsize,
            tree_node::{TransformedResult, TreeNode},
        },
        execution::SessionStateBuilder,
        prelude::{SessionConfig, SessionContext},
    };
    use datafusion_iceberg::{
        catalog::catalog::IcebergCatalog,
        planner::{iceberg_transform, IcebergQueryPlanner},
    };
    use futures::StreamExt;
    use iceberg_rust::{
        catalog::{namespace::Namespace, Catalog},
        object_store::{Bucket, ObjectStoreBuilder},
        spec::util::strip_prefix,
    };
    use object_store::ObjectStoreExt;
    use std::{sync::Arc, time::Duration};
    use testcontainers::{core::ExecCommand, runners::AsyncRunner, ImageExt};
    use testcontainers_modules::localstack::LocalStack;
    use tokio::time::sleep;
    // use testcontainers::{core::ExecCommand, runners::AsyncRunner, ImageExt};
    // use testcontainers_modules::localstack::LocalStack;

    use crate::FileCatalog;

    #[tokio::test]
    async fn test_create_update_drop_table() {
        let localstack = LocalStack::default()
            .with_env_var("SERVICES", "s3")
            .with_env_var("AWS_ACCESS_KEY_ID", "user")
            .with_env_var("AWS_SECRET_ACCESS_KEY", "password")
            .start()
            .await
            .unwrap();

        let command = localstack
            .exec(ExecCommand::new(vec![
                "awslocal",
                "s3api",
                "create-bucket",
                "--bucket",
                "warehouse",
            ]))
            .await
            .unwrap();

        while command.exit_code().await.unwrap().is_none() {
            sleep(Duration::from_millis(100)).await;
        }

        let localstack_host = localstack.get_host().await.unwrap();
        let localstack_port = localstack.get_host_port_ipv4(4566).await.unwrap();

        let object_store = ObjectStoreBuilder::s3()
            .with_config("aws_access_key_id", "user")
            .unwrap()
            .with_config("aws_secret_access_key", "password")
            .unwrap()
            .with_config(
                "endpoint",
                format!("http://{localstack_host}:{localstack_port}"),
            )
            .unwrap()
            .with_config("region", "us-east-1")
            .unwrap()
            .with_config("allow_http", "true")
            .unwrap();

        // Wait for bucket to be ready
        iceberg_rust::test_utils::wait_for_s3_bucket(&object_store, "s3://warehouse", None).await;
        // let object_store = ObjectStoreBuilder::memory();

        let iceberg_catalog: Arc<dyn Catalog> = Arc::new(
            FileCatalog::new("s3://warehouse", object_store.clone())
                .await
                .unwrap(),
        );

        let catalog = Arc::new(
            IcebergCatalog::new(iceberg_catalog.clone(), None)
                .await
                .unwrap(),
        );

        let mut config = SessionConfig::default();

        config.options_mut().execution.minimum_parallel_output_files =
            ConfigNonZeroUsize::try_new(1).unwrap();
        config
            .options_mut()
            .execution
            .parquet
            .maximum_parallel_row_group_writers = 4;

        let state = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_query_planner(Arc::new(IcebergQueryPlanner::new()))
            .build();

        let ctx = SessionContext::new_with_state(state);

        ctx.register_catalog("warehouse", catalog);

        let sql = &"CREATE SCHEMA warehouse.tpch;".to_string();

        let plan = ctx.state().create_logical_plan(sql).await.unwrap();

        let transformed = plan.transform(iceberg_transform).data().unwrap();

        ctx.execute_logical_plan(transformed)
            .await
            .unwrap()
            .collect()
            .await
            .expect("Failed to execute query plan.");

        let sql = "CREATE EXTERNAL TABLE lineitem ( 
    L_ORDERKEY BIGINT NOT NULL, 
    L_PARTKEY BIGINT NOT NULL, 
    L_SUPPKEY BIGINT NOT NULL, 
    L_LINENUMBER INT NOT NULL, 
    L_QUANTITY DOUBLE NOT NULL, 
    L_EXTENDED_PRICE DOUBLE NOT NULL, 
    L_DISCOUNT DOUBLE NOT NULL, 
    L_TAX DOUBLE NOT NULL, 
    L_RETURNFLAG CHAR NOT NULL, 
    L_LINESTATUS CHAR NOT NULL, 
    L_SHIPDATE DATE NOT NULL, 
    L_COMMITDATE DATE NOT NULL, 
    L_RECEIPTDATE DATE NOT NULL, 
    L_SHIPINSTRUCT VARCHAR NOT NULL, 
    L_SHIPMODE VARCHAR NOT NULL, 
    L_COMMENT VARCHAR NOT NULL ) STORED AS CSV LOCATION '../../datafusion_iceberg/testdata/tpch/lineitem.csv' OPTIONS ('has_header' 'false');";

        let plan = ctx.state().create_logical_plan(sql).await.unwrap();

        let transformed = plan.transform(iceberg_transform).data().unwrap();

        ctx.execute_logical_plan(transformed)
            .await
            .unwrap()
            .collect()
            .await
            .expect("Failed to execute query plan.");

        let sql = "CREATE EXTERNAL TABLE warehouse.tpch.lineitem ( 
    L_ORDERKEY BIGINT NOT NULL, 
    L_PARTKEY BIGINT NOT NULL, 
    L_SUPPKEY BIGINT NOT NULL, 
    L_LINENUMBER INT NOT NULL, 
    L_QUANTITY DOUBLE NOT NULL, 
    L_EXTENDED_PRICE DOUBLE NOT NULL, 
    L_DISCOUNT DOUBLE NOT NULL, 
    L_TAX DOUBLE NOT NULL, 
    L_RETURNFLAG CHAR NOT NULL, 
    L_LINESTATUS CHAR NOT NULL, 
    L_SHIPDATE DATE NOT NULL, 
    L_COMMITDATE DATE NOT NULL, 
    L_RECEIPTDATE DATE NOT NULL, 
    L_SHIPINSTRUCT VARCHAR NOT NULL, 
    L_SHIPMODE VARCHAR NOT NULL, 
    L_COMMENT VARCHAR NOT NULL ) STORED AS ICEBERG LOCATION 's3://warehouse/tpch/lineitem';";

        let plan = ctx.state().create_logical_plan(sql).await.unwrap();

        let transformed = plan.transform(iceberg_transform).data().unwrap();

        ctx.execute_logical_plan(transformed)
            .await
            .unwrap()
            .collect()
            .await
            .expect("Failed to execute query plan.");

        let tables = iceberg_catalog
            .clone()
            .list_tabulars(
                &Namespace::try_new(&["tpch".to_owned()]).expect("Failed to create namespace"),
            )
            .await
            .expect("Failed to list Tables");
        assert_eq!(tables[0].to_string(), "tpch.lineitem".to_owned());

        let sql = "insert into warehouse.tpch.lineitem select * from lineitem;";

        let plan = ctx.state().create_logical_plan(sql).await.unwrap();

        let transformed = plan.transform(iceberg_transform).data().unwrap();

        ctx.execute_logical_plan(transformed)
            .await
            .unwrap()
            .collect()
            .await
            .expect("Failed to execute query plan.");

        let batches = ctx
        .sql("select sum(L_QUANTITY), L_PARTKEY from warehouse.tpch.lineitem group by L_PARTKEY;")
        .await
        .expect("Failed to create plan for select")
        .collect()
        .await
        .expect("Failed to execute select query");

        let mut once = false;

        for batch in batches {
            if batch.num_rows() != 0 {
                let (amounts, product_ids) = (
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap(),
                    batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap(),
                );
                for (product_id, amount) in product_ids.iter().zip(amounts) {
                    if product_id.unwrap() == 24027 {
                        assert_eq!(amount.unwrap(), 24.0)
                    } else if product_id.unwrap() == 63700 {
                        assert_eq!(amount.unwrap(), 23.0)
                    }
                }
                once = true
            }
        }

        assert!(once);

        let object_store = object_store
            .build(Bucket::from_path("s3://warehouse").unwrap())
            .unwrap();

        let version_hint = object_store
            .get(&strip_prefix("s3://warehouse/tpch/lineitem/metadata/version-hint.text").into())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();

        assert_eq!(std::str::from_utf8(&version_hint).unwrap(), "1");

        let files = object_store.list(None).collect::<Vec<_>>().await;

        assert_eq!(
            files
                .iter()
                .filter(|x| x
                    .as_ref()
                    .unwrap()
                    .location
                    .extension()
                    .is_some_and(|x| x == "parquet"))
                .count(),
            1
        );
    }

    async fn catalog_with_files(files: &[&str], hint: Option<&str>) -> FileCatalog {
        let catalog = FileCatalog::new("/wh", ObjectStoreBuilder::memory())
            .await
            .unwrap();
        let store = catalog.default_object_store(Bucket::from_path("/wh").unwrap());
        for f in files {
            let path = format!("wh/ns/tbl/metadata/{f}");
            store.put(&path.as_str().into(), "{}".into()).await.unwrap();
        }
        if let Some(hint) = hint {
            let path = "wh/ns/tbl/metadata/version-hint.text";
            store
                .put(&path.into(), hint.to_string().into())
                .await
                .unwrap();
        }
        catalog
    }

    async fn latest(catalog: &FileCatalog) -> String {
        catalog
            .metadata_location(&iceberg_rust::catalog::identifier::Identifier::new(
                &["ns".to_string()],
                "tbl",
            ))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_version_hint_is_used_without_listing() {
        // The gap makes the listing answer (v9) differ from the hint answer (v2).
        let catalog = catalog_with_files(
            &["v1.metadata.json", "v2.metadata.json", "v9.metadata.json"],
            Some("2\n"),
        )
        .await;
        assert_eq!(
            latest(&catalog).await,
            "wh/ns/tbl/metadata/v2.metadata.json"
        );
    }

    #[tokio::test]
    async fn test_stale_version_hint_probes_forward() {
        let catalog = catalog_with_files(
            &["v1.metadata.json", "v2.metadata.json", "v3.metadata.json"],
            Some("1"),
        )
        .await;
        assert_eq!(
            latest(&catalog).await,
            "wh/ns/tbl/metadata/v3.metadata.json"
        );
    }

    #[tokio::test]
    async fn test_version_hint_compressed_file() {
        let catalog =
            catalog_with_files(&["v1.metadata.json", "v2.gz.metadata.json"], Some("2")).await;
        assert_eq!(
            latest(&catalog).await,
            "wh/ns/tbl/metadata/v2.gz.metadata.json"
        );
    }

    #[tokio::test]
    async fn test_missing_version_hint_falls_back_to_listing() {
        let catalog = catalog_with_files(&["v1.metadata.json", "v4.metadata.json"], None).await;
        assert_eq!(
            latest(&catalog).await,
            "wh/ns/tbl/metadata/v4.metadata.json"
        );
    }

    #[tokio::test]
    async fn test_unusable_version_hint_falls_back_to_listing() {
        for hint in ["7", "00002-a992f3e7-7f29-497a-976f-3456cf41ee20"] {
            let catalog =
                catalog_with_files(&["v1.metadata.json", "v4.metadata.json"], Some(hint)).await;
            assert_eq!(
                latest(&catalog).await,
                "wh/ns/tbl/metadata/v4.metadata.json"
            );
        }
    }

    #[tokio::test]
    async fn test_namespace_path_normal_case() {
        let test_struct = FileCatalog::new("/base/path", ObjectStoreBuilder::memory())
            .await
            .unwrap();
        assert_eq!(
            test_struct.namespace_path("test_namespace"),
            "/base/path/test_namespace"
        );
    }

    #[tokio::test]
    async fn test_namespace_path_s3() {
        let test_struct = FileCatalog::new("s3://base/path", ObjectStoreBuilder::memory())
            .await
            .unwrap();
        assert_eq!(
            test_struct.namespace_path("test_namespace"),
            "s3://base/path/test_namespace"
        );
    }

    #[tokio::test]
    async fn test_identifier_normal_case() {
        let test_struct = FileCatalog::new("/base/path", ObjectStoreBuilder::memory())
            .await
            .unwrap();

        let result = test_struct.identifier("/base/path/test_namespace/test_table");
        assert_eq!(result.namespace()[0], "test_namespace");
        assert_eq!(result.name(), "test_table");
    }

    #[tokio::test]
    async fn test_namespace_normal_case() {
        let test_struct = FileCatalog::new("/base/path", ObjectStoreBuilder::memory())
            .await
            .unwrap();

        let result = test_struct.namespace("/base/path/test_namespace").unwrap();
        assert_eq!(result.as_ref(), &["test_namespace".to_string()]);
    }

    // The path that comes in from object_store::ObjectStore::list_with_delimiter
    // has the LocalFileSystem root stripped (no leading "/" and no "file://"
    // scheme). Reproduce the rustice flow where the catalog is rooted at a
    // deep file:// URL and we try to recover the namespace name from a listed
    // common-prefix.
    #[tokio::test]
    async fn test_namespace_file_url_deep_prefix() {
        let test_struct = FileCatalog::new(
            "file:///tmp/rustice_test_catalog/embucket",
            ObjectStoreBuilder::memory(),
        )
        .await
        .unwrap();

        // What LocalFileSystem actually hands back for a child of
        // file:///tmp/rustice_test_catalog/embucket/demo (object_store::Path
        // strips the leading slash and the URL scheme).
        let result = test_struct
            .namespace("tmp/rustice_test_catalog/embucket/demo")
            .unwrap();
        assert_eq!(result.as_ref(), &["demo".to_string()]);
    }

    #[tokio::test]
    async fn test_identifier_file_url_deep_prefix() {
        let test_struct = FileCatalog::new(
            "file:///tmp/rustice_test_catalog/embucket",
            ObjectStoreBuilder::memory(),
        )
        .await
        .unwrap();

        let result = test_struct
            .identifier("tmp/rustice_test_catalog/embucket/demo/t1/metadata/v0.metadata.json");
        assert_eq!(result.namespace()[0], "demo");
        assert_eq!(result.name(), "t1");
    }

    #[tokio::test]
    async fn test_namespace_s3_url_deep_prefix() {
        let test_struct = FileCatalog::new("s3://bucket/wh/embucket", ObjectStoreBuilder::memory())
            .await
            .unwrap();

        // S3 list yields keys without the bucket; the leading slash is stripped.
        let result = test_struct.namespace("wh/embucket/demo").unwrap();
        assert_eq!(result.as_ref(), &["demo".to_string()]);
    }
}
