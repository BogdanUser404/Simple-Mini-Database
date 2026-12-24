### Simple Mini Database (SMDB)

Simple-Mini-Database (smdb) is a library for a lightweight, flat-indexed database format.
See usage examples in `tests/integration_test.rs`. 

### v0.3 Format:
* **File header:** `0x42, 0x59, 0x4B, 0x03` (4 bytes)

#### String names section (written twice: first for Rows, then for Columns):
* **Count:** 4 bytes (`u32`)
* **Entry format (repeated `Count` times):**
  * **ID (Row or Col):** 4 bytes (`u32`)
  * **NameLen:** 1 byte (`u8`)
  * **String:** 0–255 bytes (UTF-8)

#### Data cell header (repeated until EOF):
* **Col:** 4 bytes (`u32`)
* **Row:** 4 bytes (`u32`)
* **TypeID:** 1 byte (`u8`)
* **Data len:** 2 bytes (`u16`)
* **Payload:** `Data len` bytes