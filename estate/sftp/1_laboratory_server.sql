-- The laboratory that analyses the water of Nordhavet's wells puts its results
-- on an SFTP server. This part of the estate needs a server of yours, so the
-- daily batch leaves it out and no check holds its table. Any SFTP server will
-- do, such as the one that comes with OpenSSH.
--
-- 1. On the server, in the folder results of the account you sign in with, put
--    a file named water_samples_2026-03.csv:
--
--      sample_no,well,taken_on,chloride_mg_l,barium_mg_l
--      W-1041,NH-A-01,2026-03-02,19850.0,8.2
--      W-1042,NH-A-02,2026-03-02,33120.5,41.0
--      W-1043,NH-A-01,2026-03-16,20110.0,8.9
--
-- 2. In DeltaForge, store the password of that account as the credential
--    laboratory_password: in the app, or with CREATE CREDENTIAL in the SQL
--    editor. A server that takes a key instead: store the whole text of the
--    private key file. Neither ever goes into a file of a repository.
--
-- 3. Write where your server is, and the account, in the place of localhost and
--    nordhavet, and run this file once. A compute node on another machine does
--    not find your localhost.
--
-- 4. DeltaForge signs in only to a server it knows by its host key. Ask for the
--    key without signing in:
--
--      TEST CONNECTION laboratory;
--
--    It names the key the server showed. Compare that with what the server's
--    owner gives you (on your own server: ssh-keygen -lf on its .pub file), and
--    write it into the connection:
--
--      ALTER CONNECTION laboratory SET OPTIONS (
--        host = 'localhost', port = '22', username = 'nordhavet', path = 'results',
--        host_key_fingerprint = 'SHA256:...'
--      );
--
--    TEST CONNECTION then says that it works.

CREATE CONNECTION IF NOT EXISTS laboratory
  TYPE = sftp
  OPTIONS (host = 'localhost', port = '22', username = 'nordhavet', path = 'results')
  CREDENTIAL = laboratory_password;

-- The laboratory's folder, to read from. It holds files and never a table.
CREATE ZONE IF NOT EXISTS nh_laboratory
  CONNECTION laboratory
  COMMENT 'Results as the laboratory puts them out, on its own server';
