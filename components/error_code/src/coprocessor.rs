// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

define_error_codes!(
    "KV:Coprocessor:",

    LOCKED => ("Locked", "", ""),
    DEADLINE_EXCEEDED => ("DeadlineExceeded", "", ""),
    MAX_PENDING_TASKS_EXCEEDED => ("MaxPendingTasksExceeded", "", ""),
<<<<<<< HEAD
    OVERLOAD_PROTECTION => ("OverloadProtection", "", ""),
    REMOTE_NETWORK => ("RemoteNetwork", "", ""),
    REMOTE_SERVICE_UNAVAILABLE => ("RemoteServiceUnavailable", "", ""),
=======
    MEMORY_QUOTA_EXCEEDED => ("MemoryQuotaExceeded", "", ""),
>>>>>>> a1a8672e9 (coprocessor: limit concurrent requests by memory quota (#16662))

    INVALID_DATA_TYPE => ("InvalidDataType", "", ""),
    ENCODING => ("Encoding", "", ""),
    COLUMN_OFFSET => ("ColumnOffset", "", ""),
    UNKNOWN_SIGNATURE => ("UnknownSignature", "", ""),
    EVAL => ("Eval", "", ""),
    CORRUPTED_DATA => ("CorruptedData", "", ""),

    STORAGE_ERROR => ("StorageError", "", ""),
    INVALID_CHARACTER_STRING => ("InvalidCharacterString", "", ""),

    INVALID_MAX_TS_UPDATE => ("InvalidMaxTsUpdate", "", "")
);
