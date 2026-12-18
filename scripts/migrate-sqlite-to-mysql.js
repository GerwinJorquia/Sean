import 'dotenv/config';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import Database from 'better-sqlite3';
import { createDatabasePool, initializeDatabase } from '../server/db.js';

const ROOT = path.dirname(path.dirname(fileURLToPath(import.meta.url)));
const sourcePath = path.join(ROOT, 'data', 'mati-fare.sqlite');

async function migrate() {
  if (!fs.existsSync(sourcePath)) {
    throw new Error(`SQLite source database was not found at ${sourcePath}.`);
  }

  const sqlite = new Database(sourcePath, { readonly: true });
  const pool = createDatabasePool();
  try {
    await initializeDatabase(pool);
    const users = sqlite.prepare('SELECT id, username, password_salt, password_hash FROM users').all();
    const transactions = sqlite.prepare('SELECT * FROM transactions ORDER BY rowid').all();
    const connection = await pool.getConnection();
    let usersImported = 0;
    let transactionsImported = 0;

    try {
      await connection.beginTransaction();
      const userIds = new Map();
      for (const user of users) {
        const [existing] = await connection.execute('SELECT id FROM users WHERE username = ?', [user.username]);
        let userId;
        if (existing.length) {
          userId = existing[0].id;
        } else {
          const [result] = await connection.execute(`
            INSERT INTO users (username, password_salt, password_hash) VALUES (?, ?, ?)
          `, [user.username, user.password_salt, user.password_hash]);
          userId = result.insertId;
          usersImported += 1;
        }
        userIds.set(user.id, userId);
      }

      for (const transaction of transactions) {
        const userId = userIds.get(transaction.user_id);
        if (!userId) throw new Error(`Transaction ${transaction.id} has no matching user.`);
        const [result] = await connection.execute(`
          INSERT IGNORE INTO transactions
            (id, user_id, passenger_name, passenger_type, passenger_count,
             fare_per_passenger, total_fare, date, location)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        `, [
          transaction.id,
          userId,
          transaction.passenger_name,
          transaction.passenger_type,
          transaction.passenger_count,
          transaction.fare_per_passenger,
          transaction.total_fare,
          transaction.date,
          transaction.location
        ]);
        transactionsImported += result.affectedRows;
      }
      await connection.commit();
    } catch (error) {
      await connection.rollback();
      throw error;
    } finally {
      connection.release();
    }

    console.log(`Imported ${usersImported} account(s) and ${transactionsImported} transaction(s).`);
    console.log('Existing MySQL accounts and records were kept; SQLite sessions were not imported.');
  } finally {
    sqlite.close();
    await pool.end();
  }
}

migrate().catch(error => {
  console.error(`SQLite to MySQL migration failed: ${error.message}`);
  process.exitCode = 1;
});
