use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const MAGIC: &[u8; 3] = b"LDB";
const VERSION: u8 = 1;

const OP_PUT: u8 = 1;
const OP_DEL: u8 = 2;

type RecordId = u64;

#[derive(Debug)]
enum DbError {
    Io(io::Error),
    BadHeader,
    BadCrc {
        id: RecordId,
        expected: u32,
        actual: u32,
    },
    NotFound(RecordId),
    Deleted(RecordId),
    Corrupt(&'static str),
}

impl From<io::Error> for DbError {
    fn from(err: io::Error) -> Self {
        DbError::Io(err)
    }
}

type Result<T> = std::result::Result<T, DbError>;

#[derive(Debug, Clone)]
struct IndexEntry {
    offset: u64,
    len: u32,
    crc: u32,
    deleted: bool,
}

#[derive(Debug)]
struct LogRecord {
    id: RecordId,
    data: Vec<u8>,
}

struct Ledger {
    path: PathBuf,
    file: File,
    index: HashMap<RecordId, IndexEntry>,
    deleted: HashSet<RecordId>,
    next_id: RecordId,
}

impl Ledger {
    fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();

        let new_file = !path.exists() || std::fs::metadata(&path)?.len() == 0;

        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .append(false)
            .open(&path)?;

        if new_file {
            file.write_all(MAGIC)?;
            file.write_all(&[VERSION])?;
            file.sync_all()?;
        }

        file.seek(SeekFrom::Start(0))?;

        let mut magic = [0u8; 3];
        file.read_exact(&mut magic)?;

        let mut version = [0u8; 1];
        file.read_exact(&mut version)?;

        if &magic != MAGIC || version[0] != VERSION {
            return Err(DbError::BadHeader);
        }

        let mut db = Ledger {
            path,
            file,
            index: HashMap::new(),
            deleted: HashSet::new(),
            next_id: 1,
        };

        db.rebuild_index()?;
        db.file.seek(SeekFrom::End(0))?;

        Ok(db)
    }

    fn append(&mut self, data: &[u8]) -> Result<RecordId> {
        let id = self.next_id;
        self.next_id += 1;

        self.write_put(id, data)?;
        Ok(id)
    }

    fn get(&mut self, id: RecordId) -> Result<Vec<u8>> {
        let entry = self.index.get(&id).cloned().ok_or(DbError::NotFound(id))?;

        if entry.deleted {
            return Err(DbError::Deleted(id));
        }

        self.read_payload(id, &entry)
    }

    fn delete(&mut self, id: RecordId) -> Result<()> {
        let entry = self.index.get(&id).ok_or(DbError::NotFound(id))?;

        if entry.deleted {
            return Err(DbError::Deleted(id));
        }

        self.write_delete(id)?;
        Ok(())
    }

    fn iter(&mut self) -> Result<Vec<LogRecord>> {
        let mut ids: Vec<RecordId> = self.index.keys().copied().collect();
        ids.sort();

        let mut out = Vec::new();

        for id in ids {
            let entry = self.index.get(&id).cloned().unwrap();

            if !entry.deleted {
                let data = self.read_payload(id, &entry)?;
                out.push(LogRecord { id, data });
            }
        }

        Ok(out)
    }

    fn compact(&mut self) -> Result<()> {
        let compact_path = self.path.with_extension("compact");

        {
            let mut new_file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&compact_path)?;

            new_file.write_all(MAGIC)?;
            new_file.write_all(&[VERSION])?;

            let records = self.iter()?;

            for record in records {
                write_raw_record(&mut new_file, OP_PUT, record.id, &record.data)?;
            }

            new_file.sync_all()?;
        }

        std::fs::rename(&compact_path, &self.path)?;

        self.file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .append(false)
            .open(&self.path)?;

        self.index.clear();
        self.deleted.clear();
        self.next_id = 1;

        self.rebuild_index()?;
        self.file.seek(SeekFrom::End(0))?;

        Ok(())
    }

    fn write_put(&mut self, id: RecordId, data: &[u8]) -> Result<()> {
        let offset = self.file.seek(SeekFrom::End(0))?;
        write_raw_record(&mut self.file, OP_PUT, id, data)?;
        self.file.sync_data()?;

        let crc = crc32(data);

        self.index.insert(
            id,
            IndexEntry {
                offset,
                len: data.len() as u32,
                crc,
                deleted: false,
            },
        );

        self.deleted.remove(&id);

        Ok(())
    }

    fn write_delete(&mut self, id: RecordId) -> Result<()> {
        self.file.seek(SeekFrom::End(0))?;
        write_raw_record(&mut self.file, OP_DEL, id, &[])?;
        self.file.sync_data()?;

        if let Some(entry) = self.index.get_mut(&id) {
            entry.deleted = true;
        }

        self.deleted.insert(id);

        Ok(())
    }

    fn read_payload(&mut self, id: RecordId, entry: &IndexEntry) -> Result<Vec<u8>> {
        self.file.seek(SeekFrom::Start(entry.offset))?;

        let header =
            read_record_header(&mut self.file)?.ok_or(DbError::Corrupt("missing record header"))?;

        if header.op != OP_PUT {
            return Err(DbError::Corrupt("expected put record"));
        }

        if header.id != id {
            return Err(DbError::Corrupt("index points at wrong id"));
        }

        if header.len != entry.len {
            return Err(DbError::Corrupt("index length mismatch"));
        }

        let mut data = vec![0u8; header.len as usize];
        self.file.read_exact(&mut data)?;

        let actual = crc32(&data);

        if actual != entry.crc || actual != header.crc {
            return Err(DbError::BadCrc {
                id,
                expected: entry.crc,
                actual,
            });
        }

        Ok(data)
    }

    fn rebuild_index(&mut self) -> Result<()> {
        self.file.seek(SeekFrom::Start(5))?;

        loop {
            let offset = self.file.stream_position()?;

            let Some(header) = read_record_header(&mut self.file)? else {
                break;
            };

            let mut payload = vec![0u8; header.len as usize];

            match self.file.read_exact(&mut payload) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                    self.file.set_len(offset)?;
                    break;
                }
                Err(err) => return Err(DbError::Io(err)),
            }

            let actual = crc32(&payload);

            if actual != header.crc {
                self.file.set_len(offset)?;
                break;
            }

            match header.op {
                OP_PUT => {
                    self.index.insert(
                        header.id,
                        IndexEntry {
                            offset,
                            len: header.len,
                            crc: header.crc,
                            deleted: false,
                        },
                    );

                    self.deleted.remove(&header.id);
                    self.next_id = self.next_id.max(header.id + 1);
                }
                OP_DEL => {
                    if let Some(entry) = self.index.get_mut(&header.id) {
                        entry.deleted = true;
                    }

                    self.deleted.insert(header.id);
                    self.next_id = self.next_id.max(header.id + 1);
                }
                _ => {
                    self.file.set_len(offset)?;
                    break;
                }
            }
        }

        Ok(())
    }
}

#[derive(Debug)]
struct RecordHeader {
    op: u8,
    id: RecordId,
    len: u32,
    crc: u32,
}

fn write_raw_record(file: &mut File, op: u8, id: RecordId, payload: &[u8]) -> Result<()> {
    if payload.len() > u32::MAX as usize {
        return Err(DbError::Corrupt("payload too large"));
    }

    let len = payload.len() as u32;
    let crc = crc32(payload);

    file.write_all(&[op])?;
    file.write_all(&id.to_le_bytes())?;
    file.write_all(&len.to_le_bytes())?;
    file.write_all(&crc.to_le_bytes())?;
    file.write_all(payload)?;

    Ok(())
}

fn read_record_header(file: &mut File) -> Result<Option<RecordHeader>> {
    let mut op = [0u8; 1];

    match file.read_exact(&mut op) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(DbError::Io(err)),
    }

    let mut id = [0u8; 8];
    let mut len = [0u8; 4];
    let mut crc = [0u8; 4];

    match file.read_exact(&mut id) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(DbError::Io(err)),
    }

    match file.read_exact(&mut len) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(DbError::Io(err)),
    }

    match file.read_exact(&mut crc) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(DbError::Io(err)),
    }

    Ok(Some(RecordHeader {
        op: op[0],
        id: u64::from_le_bytes(id),
        len: u32::from_le_bytes(len),
        crc: u32::from_le_bytes(crc),
    }))
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;

    for &byte in bytes {
        crc ^= byte as u32;

        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }

    !crc
}

fn print_records(db: &mut Ledger, label: &str) -> Result<()> {
    println!("\n{label}");

    for record in db.iter()? {
        println!(
            "id={} data={:?}",
            record.id,
            String::from_utf8_lossy(&record.data)
        );
    }

    Ok(())
}

fn main() -> Result<()> {
    let path = "ledgerlite.data";

    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file("ledgerlite.compact");

    let mut db = Ledger::open(path)?;

    let a = db.append(b"hello world")?;
    let b = db.append(b"rust is fun")?;
    let c = db.append(b"append-only logs are simple")?;

    println!("created ids: {a}, {b}, {c}");

    let value = db.get(b)?;
    println!("get({b}) = {:?}", String::from_utf8_lossy(&value));

    print_records(&mut db, "after append:")?;

    db.delete(b)?;

    match db.get(b) {
        Err(DbError::Deleted(id)) => println!("record {id} was deleted"),
        other => println!("unexpected result: {other:?}"),
    }

    print_records(&mut db, "after delete:")?;

    drop(db);

    let mut reopened = Ledger::open(path)?;
    print_records(&mut reopened, "after reopen:")?;

    reopened.compact()?;
    print_records(&mut reopened, "after compact:")?;

    let d = reopened.append(b"new record after compaction")?;
    println!("new id after compact = {d}");

    print_records(&mut reopened, "final contents:")?;

    Ok(())
}
