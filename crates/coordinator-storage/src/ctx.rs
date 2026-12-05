/*! File contexts passed to table engines. */
use coordinator_files::FileStore;
use std::sync::Arc;
#[derive(Clone, Copy)]
pub struct ReadCtx<'a> {
    files: &'a Arc<dyn FileStore>,
}
impl<'a> ReadCtx<'a> {
    pub fn new(files: &'a Arc<dyn FileStore>) -> Self {
        Self { files }
    }
    pub fn files(self) -> &'a dyn FileStore {
        &**self.files
    }
    pub fn shared_files(self) -> &'a Arc<dyn FileStore> {
        self.files
    }
}
pub struct WriteCtx<'a> {
    files: &'a Arc<dyn FileStore>,
}
impl<'a> WriteCtx<'a> {
    pub fn new(files: &'a Arc<dyn FileStore>) -> Self {
        Self { files }
    }
    pub fn files(&self) -> &'a dyn FileStore {
        &**self.files
    }
    pub fn read(&self) -> ReadCtx<'a> {
        ReadCtx::new(self.files)
    }
    pub fn reborrow(&self) -> WriteCtx<'a> {
        WriteCtx::new(self.files)
    }
}
