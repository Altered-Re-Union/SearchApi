use std::sync::Arc;
use std::time::Duration;

use crate::config::Settings;
use crate::index::ReloadCoordinator;

pub use crate::index::{AppState, QuerySnapshot};

/// Default server-side timeout for `POST /internal/reload?wait=true`.
pub const DEFAULT_RELOAD_WAIT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct ServerState {
    pub app: Arc<AppState>,
    pub settings: Arc<Settings>,
    /// Coordinates reload requests and `?wait=true` completions with [`crate::index::spawn_hot_reload`].
    pub reload: Arc<ReloadCoordinator>,
    /// Bounded wait timeout for `POST /internal/reload?wait=true`.
    pub reload_wait_timeout: Duration,
}

impl ServerState {
    pub fn new(app: Arc<AppState>, settings: Arc<Settings>) -> Self {
        Self {
            app,
            settings,
            reload: Arc::default(),
            reload_wait_timeout: DEFAULT_RELOAD_WAIT_TIMEOUT,
        }
    }
}

impl ServerState {
    /// Wrap loaded app state with minimal settings for integration tests (formats disabled).
    pub fn for_test(app: AppState) -> Self {
        use crate::config::{
            ArtistsSettings, CardsSettings, CollectionsSettings, HttpIndexSettings, HttpSettings,
            IndexSettings, IndexSourceKind, ObjectStoreSettings, OverlaySettings, ReloadSettings,
            ServerSettings, Settings,
        };

        Self::new(
            Arc::new(app),
            Arc::new(Settings {
                server: ServerSettings { port: 8080 },
                http: HttpSettings::default(),
                index: IndexSettings {
                    source: IndexSourceKind::Disk,
                    path: None,
                    reload: ReloadSettings {
                        enabled: false,
                        interval_secs: None,
                        api_key: String::new(),
                    },
                    object_store: ObjectStoreSettings::default(),
                    http: HttpIndexSettings::default(),
                    overlay: OverlaySettings::default(),
                },
                formats: None,
                collections: CollectionsSettings {
                    max_memory_bytes: 1024 * 1024,
                    ..CollectionsSettings::default()
                },
                cards: CardsSettings::default(),
                artists: ArtistsSettings::default(),
            }),
        )
    }
}
