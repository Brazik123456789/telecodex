//! Directory capabilities for output IO. Paths are diagnostics, never reopened
//! for a child operation. Every ancestor is opened without following symlinks.
#[cfg(unix)]
mod platform {
    use std::{
        ffi::{CStr, CString, OsStr, OsString},
        fs::File,
        io,
        os::{
            fd::{AsRawFd, FromRawFd},
            unix::{
                ffi::{OsStrExt, OsStringExt},
                fs::MetadataExt,
            },
        },
        path::{Component, Path, PathBuf},
    };

    #[derive(Debug)]
    pub struct Directory {
        file: File,
        path: PathBuf,
    }
    const DIR_FLAGS: libc::c_int =
        libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    fn invalid(message: &str) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidInput, message)
    }
    fn name(value: &OsStr) -> io::Result<CString> {
        let mut parts = Path::new(value).components();
        if !matches!(parts.next(), Some(Component::Normal(_))) || parts.next().is_some() {
            return Err(invalid("output child must be one normal component"));
        }
        CString::new(value.as_bytes()).map_err(|_| invalid("NUL in output component"))
    }
    fn owned(fd: libc::c_int) -> io::Result<File> {
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(unsafe { File::from_raw_fd(fd) })
        }
    }

    impl Directory {
        pub fn open(path: &Path) -> io::Result<Self> {
            Self::walk(path, false)
        }
        pub fn create(path: &Path) -> io::Result<Self> {
            use std::os::unix::fs::PermissionsExt;
            if path == Path::new("/") {
                return Err(invalid("refusing root output directory"));
            }
            let directory = Self::walk(path, true)?;
            directory
                .file
                .set_permissions(std::fs::Permissions::from_mode(0o700))?;
            Ok(directory)
        }
        fn walk(path: &Path, create: bool) -> io::Result<Self> {
            if !path.is_absolute() {
                return Err(invalid("output directory must be absolute"));
            }
            let root = CString::new("/").expect("literal");
            let file = owned(unsafe { libc::open(root.as_ptr(), DIR_FLAGS) })?;
            let mut current = Self {
                file,
                path: PathBuf::from("/"),
            };
            for component in path.components() {
                let part = match component {
                    Component::RootDir => continue,
                    Component::Normal(value) => value,
                    _ => return Err(invalid("output directory has non-normal component")),
                };
                let child = name(part)?;
                let opened = owned(unsafe {
                    libc::openat(current.file.as_raw_fd(), child.as_ptr(), DIR_FLAGS)
                });
                let file = match opened {
                    Ok(file) => file,
                    Err(error) if create && error.kind() == io::ErrorKind::NotFound => {
                        let result = unsafe {
                            libc::mkdirat(current.file.as_raw_fd(), child.as_ptr(), 0o700)
                        };
                        if result != 0
                            && io::Error::last_os_error().kind() != io::ErrorKind::AlreadyExists
                        {
                            return Err(io::Error::last_os_error());
                        }
                        owned(unsafe {
                            libc::openat(current.file.as_raw_fd(), child.as_ptr(), DIR_FLAGS)
                        })?
                    }
                    Err(error) => return Err(error),
                };
                current = Self {
                    file,
                    path: current.path.join(part),
                };
            }
            Ok(current)
        }
        #[cfg(test)]
        pub fn path(&self) -> &Path {
            &self.path
        }
        pub fn ensure_linked(&self) -> io::Result<()> {
            // This check only holds cleanup/diagnostics after a rename. All IO
            // remains relative to the original descriptor even if a race follows.
            let current = Self::open(&self.path)?;
            let expected = self.file.metadata()?;
            let actual = current.file.metadata()?;
            if expected.dev() != actual.dev() || expected.ino() != actual.ino() {
                return Err(invalid("output directory identity changed"));
            }
            Ok(())
        }
        pub fn names(&self, limit: usize) -> io::Result<Vec<OsString>> {
            // Open a new description so repeated enumeration has an independent
            // offset. fdopendir owns it; closedir closes it on every return path.
            let dot = CString::new(".").expect("literal");
            let fd =
                owned(unsafe { libc::openat(self.file.as_raw_fd(), dot.as_ptr(), DIR_FLAGS) })?;
            use std::os::fd::IntoRawFd;
            let raw = fd.into_raw_fd();
            let pointer = unsafe { libc::fdopendir(raw) };
            if pointer.is_null() {
                let error = io::Error::last_os_error();
                unsafe {
                    libc::close(raw);
                }
                return Err(error);
            }
            struct Stream(*mut libc::DIR);
            impl Drop for Stream {
                fn drop(&mut self) {
                    unsafe {
                        libc::closedir(self.0);
                    }
                }
            }
            let stream = Stream(pointer);
            let mut names = Vec::new();
            while names.len() < limit {
                // Clear errno to distinguish end-of-directory from an IO error.
                #[cfg(any(target_os = "linux", target_os = "android"))]
                unsafe {
                    *libc::__errno_location() = 0;
                }
                #[cfg(any(
                    target_os = "macos",
                    target_os = "ios",
                    target_os = "freebsd",
                    target_os = "openbsd",
                    target_os = "netbsd",
                    target_os = "dragonfly"
                ))]
                unsafe {
                    *libc::__error() = 0;
                }
                let entry = unsafe { libc::readdir(stream.0) };
                if entry.is_null() {
                    let error = io::Error::last_os_error();
                    if error.raw_os_error().unwrap_or(0) != 0 {
                        return Err(error);
                    }
                    break;
                }
                let bytes = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) }.to_bytes();
                if bytes != b"." && bytes != b".." {
                    names.push(OsString::from_vec(bytes.to_vec()));
                }
            }
            names.sort();
            Ok(names)
        }
        fn mode(&self, value: &OsStr) -> io::Result<libc::mode_t> {
            let value = name(value)?;
            let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
            if unsafe {
                libc::fstatat(
                    self.file.as_raw_fd(),
                    value.as_ptr(),
                    stat.as_mut_ptr(),
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            } != 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(unsafe { stat.assume_init() }.st_mode & libc::S_IFMT)
        }
        pub fn is_regular(&self, value: &OsStr) -> io::Result<bool> {
            Ok(self.mode(value)? == libc::S_IFREG)
        }
        pub fn open_file(&self, value: &OsStr) -> io::Result<File> {
            let value = name(value)?;
            let file = owned(unsafe {
                libc::openat(
                    self.file.as_raw_fd(),
                    value.as_ptr(),
                    libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
                )
            })?;
            if !file.metadata()?.is_file() {
                return Err(invalid("output is not a regular file"));
            }
            Ok(file)
        }
        pub fn create_file(&self, value: &OsStr) -> io::Result<File> {
            let value = name(value)?;
            owned(unsafe {
                libc::openat(
                    self.file.as_raw_fd(),
                    value.as_ptr(),
                    libc::O_RDWR
                        | libc::O_CREAT
                        | libc::O_EXCL
                        | libc::O_NOFOLLOW
                        | libc::O_NONBLOCK
                        | libc::O_CLOEXEC,
                    0o600,
                )
            })
        }
        pub fn sync(&self) -> io::Result<()> {
            self.file.sync_all()
        }
        fn child_dir(&self, value: &OsStr) -> io::Result<Self> {
            let child = name(value)?;
            Ok(Self {
                file: owned(unsafe {
                    libc::openat(self.file.as_raw_fd(), child.as_ptr(), DIR_FLAGS)
                })?,
                path: self.path.join(value),
            })
        }
        fn clear(&self, budget: &mut usize, depth: usize) -> io::Result<()> {
            if depth > 32 {
                return Err(invalid("output cleanup depth exceeded"));
            }
            // Operate in bounded batches; unlink changes the next enumeration.
            loop {
                let names = self.names(128)?;
                if names.is_empty() {
                    return Ok(());
                }
                for value in names {
                    if *budget == 0 {
                        return Err(invalid("output cleanup entry budget exceeded"));
                    }
                    *budget -= 1;
                    let directory = self.mode(&value)? == libc::S_IFDIR;
                    if directory {
                        self.child_dir(&value)?.clear(budget, depth + 1)?;
                    }
                    let child = name(&value)?;
                    let flags = if directory { libc::AT_REMOVEDIR } else { 0 };
                    if unsafe { libc::unlinkat(self.file.as_raw_fd(), child.as_ptr(), flags) } != 0
                    {
                        return Err(io::Error::last_os_error());
                    }
                }
            }
        }
    }
    pub fn remove_tree(path: &Path) -> io::Result<()> {
        let parent = Directory::open(
            path.parent()
                .ok_or_else(|| invalid("missing output parent"))?,
        )?;
        let value = path
            .file_name()
            .ok_or_else(|| invalid("missing output name"))?;
        parent.child_dir(value)?.clear(&mut 4096, 0)?;
        let value = name(value)?;
        if unsafe { libc::unlinkat(parent.file.as_raw_fd(), value.as_ptr(), libc::AT_REMOVEDIR) }
            != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    pub fn remove_file(path: &Path) -> io::Result<()> {
        let parent = Directory::open(
            path.parent()
                .ok_or_else(|| invalid("missing output parent"))?,
        )?;
        let value = name(
            path.file_name()
                .ok_or_else(|| invalid("missing output name"))?,
        )?;
        if unsafe { libc::unlinkat(parent.file.as_raw_fd(), value.as_ptr(), 0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

#[cfg(not(unix))]
mod platform {
    use std::{
        ffi::{OsStr, OsString},
        fs::File,
        io,
        path::{Path, PathBuf},
    };
    #[derive(Debug)]
    pub struct Directory {
        path: PathBuf,
    }
    fn unsupported<T>() -> io::Result<T> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "secure output directory IO requires Unix",
        ))
    }
    impl Directory {
        pub fn open(_: &Path) -> io::Result<Self> {
            unsupported()
        }
        pub fn create(_: &Path) -> io::Result<Self> {
            unsupported()
        }
        #[cfg(test)]
        pub fn path(&self) -> &Path {
            &self.path
        }
        pub fn ensure_linked(&self) -> io::Result<()> {
            unsupported()
        }
        pub fn names(&self, _: usize) -> io::Result<Vec<OsString>> {
            unsupported()
        }
        pub fn is_regular(&self, _: &OsStr) -> io::Result<bool> {
            unsupported()
        }
        pub fn open_file(&self, _: &OsStr) -> io::Result<File> {
            unsupported()
        }
        pub fn create_file(&self, _: &OsStr) -> io::Result<File> {
            unsupported()
        }
        pub fn sync(&self) -> io::Result<()> {
            unsupported()
        }
    }
    pub fn remove_tree(_: &Path) -> io::Result<()> {
        unsupported()
    }
    pub fn remove_file(_: &Path) -> io::Result<()> {
        unsupported()
    }
}
pub use platform::{Directory, remove_file, remove_tree};

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::{ffi::OsStr, fs, io::Write, os::unix::fs::symlink};

    #[test]
    fn directory_and_file_symlinks_are_never_followed() {
        let temporary = tempfile::tempdir().unwrap();
        // The system temp path may use a symlink (for example, /var on macOS).
        let root = temporary.path().canonicalize().unwrap();
        let outside = root.join("outside");
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("canary"), "private fixture").unwrap();
        symlink(&outside, root.join("source-parent")).unwrap();
        assert!(Directory::open(&root.join("source-parent")).is_err());
        assert!(Directory::open(&root.join("source-parent/child")).is_err());
        assert!(Directory::create(&root.join("source-parent/archive")).is_err());
        assert!(!outside.join("archive").exists());
        let real = Directory::create(&root.join("real")).unwrap();
        symlink(outside.join("canary"), root.join("real/child-link")).unwrap();
        assert!(!real.is_regular(OsStr::new("child-link")).unwrap());
        assert!(real.open_file(OsStr::new("child-link")).is_err());
        assert!(remove_tree(&root.join("source-parent")).is_err());
        assert_eq!(
            fs::read_to_string(outside.join("canary")).unwrap(),
            "private fixture"
        );
    }

    #[test]
    fn pinned_descriptors_survive_parent_swap_without_read_write_or_expiry_escape() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap();
        let parent = root.join("owned");
        let out = parent.join("out");
        let archive = parent.join("archive");
        fs::create_dir_all(&out).unwrap();
        fs::write(out.join("answer.txt"), "owned output").unwrap();
        let source = Directory::open(&out).unwrap();
        let target = Directory::create(&archive).unwrap();
        let outside = root.join("outside");
        fs::create_dir_all(outside.join("out")).unwrap();
        fs::create_dir(outside.join("archive")).unwrap();
        fs::write(outside.join("out/answer.txt"), "private canary").unwrap();
        fs::write(outside.join("archive/canary"), "keep private").unwrap();
        let saved = root.join("owned-before-swap");
        fs::rename(&parent, &saved).unwrap();
        symlink(&outside, &parent).unwrap();
        let bytes =
            crate::delivery::read_file(source.open_file(OsStr::new("answer.txt")).unwrap(), 12)
                .unwrap();
        assert_eq!(bytes, b"owned output");
        let mut file = target.create_file(OsStr::new("saved.txt")).unwrap();
        file.write_all(&bytes).unwrap();
        file.sync_all().unwrap();
        assert_eq!(
            fs::read(saved.join("archive/saved.txt")).unwrap(),
            b"owned output"
        );
        assert!(!outside.join("archive/saved.txt").exists());
        assert!(source.ensure_linked().is_err());
        assert!(target.ensure_linked().is_err());
        assert!(remove_tree(&archive).is_err());
        assert_eq!(
            fs::read_to_string(outside.join("archive/canary")).unwrap(),
            "keep private"
        );
        // Positive fd-relative expiry removes only the owned directory, and
        // unlinks a child link without traversing it.
        symlink(&outside, saved.join("archive/external-child")).unwrap();
        remove_tree(&saved.join("archive")).unwrap();
        assert!(outside.join("archive/canary").exists());
    }
}
