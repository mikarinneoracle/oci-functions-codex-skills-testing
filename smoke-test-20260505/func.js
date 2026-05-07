const fdk = require("@fnproject/fdk");
const common = require("oci-common");
const database = require("oci-database");
const oracledb = require("oracledb");
const AdmZip = require("adm-zip");
const fs = require("fs/promises");
const path = require("path");
const os = require("os");
const crypto = require("crypto");
const { Readable } = require("stream");

let rpProviderPromise;
let dbClientPromise;
let poolPromise;

async function getResourcePrincipalProvider() {
  if (!rpProviderPromise) {
    rpProviderPromise = (async () => {
      const rp = common.ResourcePrincipalAuthenticationDetailsProvider;

      // Different oci-common versions expose different constructors/builders.
      if (rp && typeof rp.builder === "function") {
        const maybeBuilt = rp.builder();
        if (maybeBuilt && typeof maybeBuilt.build === "function") {
          return await maybeBuilt.build();
        }
        return await maybeBuilt;
      }

      if (typeof rp === "function") {
        return new rp();
      }

      throw new Error("Unsupported ResourcePrincipalAuthenticationDetailsProvider API shape.");
    })();
  }
  return rpProviderPromise;
}

function extractRegionFromAdbOcid(autonomousDatabaseId) {
  if (!autonomousDatabaseId) {
    return "";
  }
  const parts = String(autonomousDatabaseId).split(".");
  // ADB OCID format includes region as segment 4: ocid1.autonomousdatabase.oc1.<region>....
  return parts.length > 4 ? parts[3] : "";
}

function resolveRegion(autonomousDatabaseId) {
  const rpRegion =
    process.env.OCI_RESOURCE_PRINCIPAL_REGION ||
    process.env.OCI_REGION ||
    process.env.OCI_RESOURCE_PRINCIPAL_REGION_FOR_LEAF_RESOURCE;
  return rpRegion || extractRegionFromAdbOcid(autonomousDatabaseId);
}

async function getDatabaseClient(autonomousDatabaseId) {
  if (!dbClientPromise) {
    dbClientPromise = (async () => {
      const authenticationDetailsProvider = await getResourcePrincipalProvider();
      const client = new database.DatabaseClient({ authenticationDetailsProvider });

      const region = resolveRegion(autonomousDatabaseId);
      if (region) {
        // Set endpoint explicitly to avoid region metadata mismatches across SDK versions.
        client.endpoint = `https://database.${region}.oraclecloud.com`;
      }
      return client;
    })();
  }
  return dbClientPromise;
}

async function lookupAutonomousDatabase(autonomousDatabaseId) {
  const client = await getDatabaseClient(autonomousDatabaseId);
  const response = await client.getAutonomousDatabase({ autonomousDatabaseId });
  return response.autonomousDatabase;
}

function streamToBuffer(readable) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    readable.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
    readable.on("end", () => resolve(Buffer.concat(chunks)));
    readable.on("error", reject);
  });
}

async function webReadableStreamToBuffer(stream) {
  const reader = stream.getReader();
  const chunks = [];
  while (true) {
    const { done, value } = await reader.read();
    if (done) {
      break;
    }
    chunks.push(Buffer.from(value));
  }
  return Buffer.concat(chunks);
}

async function asyncIterableToBuffer(iterable) {
  const chunks = [];
  for await (const chunk of iterable) {
    chunks.push(Buffer.from(chunk));
  }
  return Buffer.concat(chunks);
}

function toBase64FromUnknown(payload) {
  if (!payload) {
    return "";
  }
  if (Buffer.isBuffer(payload)) {
    return payload.toString("base64");
  }
  if (payload instanceof Uint8Array) {
    return Buffer.from(payload).toString("base64");
  }
  if (payload instanceof ArrayBuffer) {
    return Buffer.from(new Uint8Array(payload)).toString("base64");
  }
  if (typeof payload === "string") {
    const trimmed = payload.trim();
    // If OCI SDK already returned a base64 payload, preserve it.
    if (/^[A-Za-z0-9+/=\r\n]+$/.test(trimmed) && trimmed.length > 100) {
      return trimmed.replace(/\s+/g, "");
    }
    return Buffer.from(payload, "binary").toString("base64");
  }
  if (Array.isArray(payload) && payload.every((v) => Number.isInteger(v) && v >= 0 && v <= 255)) {
    return Buffer.from(payload).toString("base64");
  }
  if (
    payload &&
    typeof payload === "object" &&
    payload.type === "Buffer" &&
    Array.isArray(payload.data)
  ) {
    return Buffer.from(payload.data).toString("base64");
  }
  return "";
}

async function generateAutonomousDatabaseWallet(autonomousDatabaseId, walletPassword) {
  const client = await getDatabaseClient(autonomousDatabaseId);
  const response = await client.generateAutonomousDatabaseWallet({
    autonomousDatabaseId,
    generateAutonomousDatabaseWalletDetails: {
      password: walletPassword,
    },
  });

  const candidates = [
    response && response.value,
    response && response.data,
    response && response.body,
    response,
  ];

  for (const candidate of candidates) {
    const asBase64 = toBase64FromUnknown(candidate);
    if (asBase64) {
      return asBase64;
    }

    if (candidate && typeof candidate.pipe === "function") {
      const walletBuffer = await streamToBuffer(candidate);
      return walletBuffer.toString("base64");
    }
    if (candidate && typeof candidate.getReader === "function") {
      const walletBuffer = await webReadableStreamToBuffer(candidate);
      return walletBuffer.toString("base64");
    }
    if (candidate && typeof candidate.arrayBuffer === "function") {
      const ab = await candidate.arrayBuffer();
      return Buffer.from(new Uint8Array(ab)).toString("base64");
    }
    if (candidate && typeof candidate[Symbol.asyncIterator] === "function") {
      const walletBuffer = await asyncIterableToBuffer(candidate);
      return walletBuffer.toString("base64");
    }
    if (candidate && typeof candidate.read === "function") {
      const walletBuffer = await streamToBuffer(Readable.from(candidate));
      return walletBuffer.toString("base64");
    }

    if (candidate && typeof candidate === "object") {
      const nestedKeys = ["content", "value", "data", "body"];
      for (const key of nestedKeys) {
        const nested = candidate[key];
        const nestedBase64 = toBase64FromUnknown(nested);
        if (nestedBase64) {
          return nestedBase64;
        }
        if (nested && typeof nested.pipe === "function") {
          const walletBuffer = await streamToBuffer(nested);
          return walletBuffer.toString("base64");
        }
      }
    }
  }

  const responseKeys =
    response && typeof response === "object" ? Object.keys(response).join(",") : typeof response;
  throw new Error(`Unexpected wallet payload type from OCI SDK. response_keys=${responseKeys}`);
}

function walletDirFor(adbId) {
  const hash = crypto.createHash("sha256").update(adbId).digest("hex").slice(0, 16);
  return path.join(os.tmpdir(), `adb-wallet-${hash}`);
}

async function ensureWalletExtracted(autonomousDatabaseId, walletPassword) {
  const walletDir = walletDirFor(autonomousDatabaseId);
  const tnsPath = path.join(walletDir, "tnsnames.ora");
  try {
    await fs.access(tnsPath);
    return walletDir;
  } catch (_) {
    // Wallet not extracted yet.
  }

  await fs.mkdir(walletDir, { recursive: true });
  const walletBase64 = await generateAutonomousDatabaseWallet(autonomousDatabaseId, walletPassword);
  const zipPath = path.join(walletDir, "wallet.zip");
  await fs.writeFile(zipPath, Buffer.from(walletBase64, "base64"));

  const zip = new AdmZip(zipPath);
  zip.extractAllTo(walletDir, true);
  return walletDir;
}

async function listWalletAliases(walletDir) {
  const tnsPath = path.join(walletDir, "tnsnames.ora");
  const content = await fs.readFile(tnsPath, "utf8");
  const aliases = [];
  const re = /^([A-Za-z0-9._-]+)\s*=/gm;
  let match;
  while ((match = re.exec(content)) !== null) {
    aliases.push(match[1]);
  }
  return aliases;
}

function pickConnectString(explicitConnectString, aliases) {
  if (explicitConnectString) {
    return explicitConnectString;
  }
  const high = aliases.find((a) => /_high$/i.test(a));
  return high || aliases[0] || null;
}

async function getPool({
  autonomousDatabaseId,
  walletPassword,
  dbUser,
  dbPassword,
  connectString,
}) {
  if (!poolPromise) {
    poolPromise = (async () => {
      const walletDir = await ensureWalletExtracted(autonomousDatabaseId, walletPassword);
      const aliases = await listWalletAliases(walletDir);
      const resolvedConnectString = pickConnectString(connectString, aliases);
      if (!resolvedConnectString) {
        throw new Error("No connect string alias found in wallet tnsnames.ora.");
      }

      const pool = await oracledb.createPool({
        user: dbUser,
        password: dbPassword,
        connectString: resolvedConnectString,
        configDir: walletDir,
        walletLocation: walletDir,
        walletPassword,
        poolMin: 1,
        poolMax: 4,
        poolIncrement: 1,
      });

      return { pool, resolvedConnectString, aliases };
    })();
  }
  return poolPromise;
}

fdk.handle(async function handler(input) {
  const action = input && input.action ? String(input.action) : "hello";

  if (action === "adb_info") {
    const autonomousDatabaseId =
      (input && input.autonomousDatabaseId) || process.env.AUTONOMOUS_DATABASE_OCID;

    if (!autonomousDatabaseId) {
      return {
        error:
          "Missing autonomousDatabaseId. Provide it in input or set AUTONOMOUS_DATABASE_OCID.",
      };
    }

    try {
      const adb = await lookupAutonomousDatabase(autonomousDatabaseId);
      return {
        autonomousDatabaseId: adb.id,
        displayName: adb.displayName,
        lifecycleState: adb.lifecycleState,
        dbWorkload: adb.dbWorkload,
      };
    } catch (err) {
      return {
        error: "Failed to read Autonomous Database with Resource Principal.",
        message: err && err.message ? err.message : String(err),
      };
    }
  }

  if (action === "adb_wallet") {
    const autonomousDatabaseId =
      (input && input.autonomousDatabaseId) || process.env.AUTONOMOUS_DATABASE_OCID;
    const walletPassword =
      (input && input.walletPassword) || process.env.AUTONOMOUS_DATABASE_WALLET_PASSWORD;

    if (!autonomousDatabaseId) {
      return {
        error:
          "Missing autonomousDatabaseId. Provide it in input or set AUTONOMOUS_DATABASE_OCID.",
      };
    }
    if (!walletPassword) {
      return {
        error:
          "Missing walletPassword. Provide it in input or set AUTONOMOUS_DATABASE_WALLET_PASSWORD.",
      };
    }

    try {
      const walletBase64 = await generateAutonomousDatabaseWallet(
        autonomousDatabaseId,
        walletPassword
      );
      return {
        autonomousDatabaseId,
        walletBase64,
      };
    } catch (err) {
      return {
        error: "Failed to generate Autonomous Database wallet with Resource Principal.",
        message: err && err.message ? err.message : String(err),
      };
    }
  }

  if (action === "adb_test_query") {
    const autonomousDatabaseId =
      (input && input.autonomousDatabaseId) || process.env.AUTONOMOUS_DATABASE_OCID;
    const walletPassword =
      (input && input.walletPassword) ||
      process.env.AUTONOMOUS_DATABASE_WALLET_PASSWORD ||
      process.env.DB_PASSWORD;
    const dbUser = (input && input.dbUser) || process.env.DB_USER;
    const dbPassword = (input && input.dbPassword) || process.env.DB_PASSWORD;
    const connectString = (input && input.connectString) || process.env.DB_CONNECT_STRING;
    const sql = (input && input.sql) || "select systimestamp as current_ts from dual";

    if (!autonomousDatabaseId) {
      return {
        error:
          "Missing autonomousDatabaseId. Provide it in input or set AUTONOMOUS_DATABASE_OCID.",
      };
    }
    if (!walletPassword) {
      return {
        error:
          "Missing walletPassword. Provide it in input or set AUTONOMOUS_DATABASE_WALLET_PASSWORD.",
      };
    }
    if (!dbUser || !dbPassword) {
      return {
        error: "Missing DB credentials. Provide dbUser/dbPassword or set DB_USER/DB_PASSWORD.",
      };
    }

    let connection;
    try {
      const { pool, resolvedConnectString, aliases } = await getPool({
        autonomousDatabaseId,
        walletPassword,
        dbUser,
        dbPassword,
        connectString,
      });
      connection = await pool.getConnection();
      const result = await connection.execute(sql, [], {
        outFormat: oracledb.OUT_FORMAT_OBJECT,
      });
      return {
        autonomousDatabaseId,
        connectString: resolvedConnectString,
        walletAliases: aliases,
        rows: result.rows || [],
      };
    } catch (err) {
      return {
        error: "Failed wallet extract / pool creation / test query.",
        message: err && err.message ? err.message : String(err),
      };
    } finally {
      if (connection) {
        try {
          await connection.close();
        } catch (_) {
          // Ignore close errors in response path.
        }
      }
    }
  }

  const name = input && input.name ? input.name : "World";
  return { message: "Hello " + name };
});
