/**
 * SMART X 8 - Unified Backend & Data Storage Engine
 * Manages participant registrations, payment transactions, admin authentication,
 * Cloud Firestore synchronization, and intelligent deduplication.
 */

(function (window) {
    'use strict';

    const STORAGE_KEY = 'hackathonRegistrations';
    const PASS_KEY = 'smartx8_admin_password';
    const AUTH_KEY = 'smartx8_admin_authenticated';
    const AUTH_SESSION_KEY = 'smartx8_admin_session';
    const AUTH_SESSION_TTL_MS = 12 * 60 * 60 * 1000;
    const INIT_KEY = 'smartx8_db_initialized';
    const AUTO_SEEDED_KEY = 'smartx8_auto_seeded';
    const CLOUD_SYNCED_KEY = 'smartx8_cloud_synced';

    const DEFAULT_ADMIN_USERS = ['admin', 'smartx8'];
    const DEFAULT_PASSWORDS = ['aids8', 'smartx8', 'smartx8@2026'];

    let activeUnsubscribe = null;
    let lastCloudStatus = 'initializing';

    /**
     * Get the initialized Firebase bridge if available
     */
    function getFirebase() {
        return window.SmartXFirebase && window.SmartXFirebase.isReady
            ? window.SmartXFirebase
            : null;
    }

    /**
     * Run an async Firebase task safely without blocking synchronous UI
     */
    function runFirebaseTask(taskFn) {
        const fb = getFirebase();
        if (fb) {
            return Promise.resolve()
                .then(() => taskFn(fb))
                .catch((err) => {
                    console.warn('Firebase sync error:', err);
                    return null;
                });
        }

        if (window.SmartXFirebaseReady && typeof window.SmartXFirebaseReady.then === 'function') {
            return window.SmartXFirebaseReady
                .then((readyFb) => (readyFb ? taskFn(readyFb) : null))
                .catch((err) => {
                    console.warn('Firebase deferred sync error:', err);
                    return null;
                });
        }

        return new Promise((resolve) => {
            const onReady = (event) => {
                window.removeEventListener('smartx-firebase-ready', onReady);
                const readyFb = (event && event.detail) || getFirebase();
                if (!readyFb) {
                    resolve(null);
                    return;
                }
                Promise.resolve()
                    .then(() => taskFn(readyFb))
                    .then(resolve)
                    .catch((err) => {
                        console.warn('Firebase event sync error:', err);
                        resolve(null);
                    });
            };
            window.addEventListener('smartx-firebase-ready', onReady);
        });
    }

    /**
     * Strip Firestore-only metadata (like serverTimestamp objects) before caching locally
     */
    function toLocalRecord(record) {
        if (!record || typeof record !== 'object') return record;
        const copy = { ...record };
        delete copy.updatedAt;
        return copy;
    }

    /**
     * Clean phone number to compare digits (strips country code, spaces, dashes)
     */
    function normalizePhone(phone) {
        if (!phone) return '';
        const digits = String(phone).replace(/\D/g, '');
        return digits.length >= 10 ? digits.slice(-10) : digits;
    }

    /**
     * Normalize name string for loose comparison
     */
    function normalizeName(name) {
        if (!name) return '';
        return String(name)
            .toLowerCase()
            .replace(/[^a-z0-9]/g, '')
            .trim();
    }

    /**
     * Normalize string for comparison
     */
    function normalizeStr(str) {
        if (!str) return '';
        return String(str).toLowerCase().trim();
    }

    /**
     * Check if two participant records represent the same person / registration
     */
    function areDuplicates(r1, r2) {
        if (!r1 || !r2) return false;

        // 1. Exact registration ID match
        if (r1.registrationId && r2.registrationId) {
            if (normalizeStr(r1.registrationId) === normalizeStr(r2.registrationId)) {
                return true;
            }
        }

        // 2. Email match (emails are globally unique per participant)
        if (r1.email && r2.email) {
            if (normalizeStr(r1.email) === normalizeStr(r2.email)) {
                return true;
            }
        }

        // 3. Phone number match (10-digit normalized)
        const p1 = normalizePhone(r1.phone);
        const p2 = normalizePhone(r2.phone);
        if (p1 && p2 && p1 === p2 && p1.length >= 8) {
            return true;
        }

        // 4. Same participant name AND same college
        const n1 = normalizeName(r1.fullname);
        const n2 = normalizeName(r2.fullname);
        const c1 = normalizeStr(r1.college);
        const c2 = normalizeStr(r2.college);
        if (n1 && n2 && n1 === n2 && c1 && c2 && (c1.includes(c2) || c2.includes(c1))) {
            return true;
        }

        return false;
    }

    /**
     * Merge two duplicate records into one canonical, complete record
     */
    function mergeRecords(primary, secondary) {
        const isPrimaryConfirmed = primary.status === 'Confirmed' || primary.status === 'Verified';
        const isSecConfirmed = secondary.status === 'Confirmed' || secondary.status === 'Verified';

        const base = isSecConfirmed && !isPrimaryConfirmed ? { ...secondary } : { ...primary };
        const other = base === primary ? secondary : primary;

        return {
            registrationId: base.registrationId || other.registrationId || ('SMARTX8-REG-' + Math.floor(10000 + Math.random() * 90000)),
            fullname: base.fullname || other.fullname || 'Participant',
            email: base.email || other.email || '',
            phone: base.phone || other.phone || '',
            college: base.college || other.college || '',
            year: base.year || other.year || 'Student',
            track: base.track || other.track || 'Agentic AI',
            teamsize: base.teamsize || other.teamsize || 'Individual',
            teamMembers: base.teamMembers || other.teamMembers || '',
            amount: Math.max(Number(base.amount) || 0, Number(other.amount) || 0) || 300,
            paymentMethod: base.paymentMethod || other.paymentMethod || 'upi',
            utrNumber: (base.utrNumber && !base.utrNumber.startsWith('UTR')) ? base.utrNumber : (other.utrNumber || base.utrNumber || ''),
            transactionId: base.transactionId || other.transactionId || ('TXN-SMARTX8-' + Date.now().toString().slice(-6)),
            status: (isPrimaryConfirmed || isSecConfirmed) ? 'Confirmed' : (base.status || other.status || 'Pending Verification'),
            timestamp: base.timestamp || other.timestamp || new Date().toLocaleString(),
            confirmedAt: base.confirmedAt || other.confirmedAt || (isPrimaryConfirmed || isSecConfirmed ? (base.timestamp || new Date().toLocaleString()) : undefined),
            verifiedAt: base.verifiedAt || other.verifiedAt
        };
    }

    /**
     * Deduplicate an array of registration records
     */
    function deduplicate(list) {
        if (!Array.isArray(list)) return [];
        const unique = [];

        for (const item of list) {
            if (!item || (!item.fullname && !item.email && !item.phone && !item.registrationId)) {
                continue;
            }

            const existingIdx = unique.findIndex(existing => areDuplicates(existing, item));
            if (existingIdx >= 0) {
                unique[existingIdx] = mergeRecords(unique[existingIdx], item);
            } else {
                unique.push(toLocalRecord(item));
            }
        }

        return unique;
    }

    /**
     * Built-in verified sample records for demo purposes
     */
    function getSampleRecords() {
        return [
            {
                registrationId: 'SMARTX8-2026-A101',
                fullname: 'Karthik Raja S',
                email: 'karthik.ai@gmail.com',
                phone: '+91 9842155678',
                college: 'NSN CET Karur',
                year: '3rd Year',
                track: 'Agentic AI',
                teamsize: '2 Members',
                teamMembers: 'Siva K (3rd Year, AI&DS)',
                amount: 600,
                paymentMethod: 'upi',
                utrNumber: '425918736452',
                transactionId: 'TXN-UPI-89214',
                status: 'Confirmed',
                timestamp: '22/09/2026, 05:40:12',
                confirmedAt: '22/09/2026, 05:40:12'
            },
            {
                registrationId: 'SMARTX8-2026-B204',
                fullname: 'Priya Dharshini M',
                email: 'priya.ds@kongu.edu',
                phone: '+91 9443218765',
                college: 'Kongu Engineering College',
                year: '4th Year',
                track: 'Generative AI',
                teamsize: 'Individual',
                teamMembers: '',
                amount: 300,
                paymentMethod: 'card',
                utrNumber: '528194726154',
                transactionId: 'TXN-CARD-77412',
                status: 'Confirmed',
                timestamp: '22/09/2026, 05:41:30',
                confirmedAt: '22/09/2026, 05:41:30'
            },
            {
                registrationId: 'SMARTX8-2026-C309',
                fullname: 'Arun Kumar V',
                email: 'arun.innovator@psgtech.ac.in',
                phone: '+91 9840192837',
                college: 'PSG Tech Coimbatore',
                year: '2nd Year',
                track: 'Climate Tech',
                teamsize: '4 Members',
                teamMembers: 'Deepak R, Naveen M, Praveen S',
                amount: 1200,
                paymentMethod: 'upi',
                utrNumber: '491827364512',
                transactionId: 'TXN-UPI-61298',
                status: 'Confirmed',
                timestamp: '22/09/2026, 05:42:45',
                confirmedAt: '22/09/2026, 05:42:45'
            }
        ];
    }

    /**
     * Save deduplicated list to localStorage cache
     */
    function writeLocalCache(list, options = {}) {
        try {
            localStorage.setItem(STORAGE_KEY, JSON.stringify(list));
            localStorage.setItem(INIT_KEY, 'true');
            if (options.clearAutoSeeded) {
                localStorage.removeItem(AUTO_SEEDED_KEY);
            }
            if (options.markCloudSynced) {
                localStorage.setItem(CLOUD_SYNCED_KEY, 'true');
            }
        } catch (err) {
            console.error('Error writing local registration cache:', err);
        }
    }

    /**
     * Apply incoming cloud list to localStorage cache cleanly
     */
    function applyCloudSnapshot(cloudList) {
        const cleanCloud = deduplicate(Array.isArray(cloudList) ? cloudList : []);
        writeLocalCache(cleanCloud, { clearAutoSeeded: true, markCloudSynced: true });
        return cleanCloud;
    }

    /**
     * SmartXBackend Service
     */
    const SmartXBackend = {
        STORAGE_KEY,
        PASS_KEY,
        AUTH_KEY,

        /**
         * Retrieve all registrations from local cache.
         * Automatically deduplicates and updates storage if autoDedupe is true.
         */
        getAll(autoDedupe = true) {
            let list = [];
            const raw = localStorage.getItem(STORAGE_KEY);
            const isInitialized = localStorage.getItem(INIT_KEY) === 'true';

            try {
                if (raw !== null) {
                    const parsed = JSON.parse(raw);
                    if (Array.isArray(parsed)) {
                        list = parsed;
                    }
                }
            } catch (err) {
                console.error('Error reading registrations from storage:', err);
                list = [];
            }

            // Seed sample data locally only on first launch before cloud sync
            if (raw === null && !isInitialized) {
                list = getSampleRecords();
                try {
                    localStorage.setItem(STORAGE_KEY, JSON.stringify(list));
                    localStorage.setItem(INIT_KEY, 'true');
                    localStorage.setItem(AUTO_SEEDED_KEY, 'true');
                } catch (e) { }
                return {
                    registrations: list,
                    duplicatesRemoved: 0,
                    totalCount: list.length
                };
            }

            if (!autoDedupe || list.length === 0) {
                return {
                    registrations: list,
                    duplicatesRemoved: 0,
                    totalCount: list.length
                };
            }

            const initialLength = list.length;
            const deduplicated = deduplicate(list);
            const duplicatesRemoved = initialLength - deduplicated.length;

            if (duplicatesRemoved > 0) {
                writeLocalCache(deduplicated);
            }

            return {
                registrations: deduplicated,
                duplicatesRemoved: duplicatesRemoved,
                totalCount: deduplicated.length
            };
        },

        /**
         * Fetch latest registrations from Firebase Firestore and update local cache.
         * If Firestore is empty on first-ever cloud sync and non-auto-seeded local records exist,
         * uploads those local records to Firestore instead of erasing them.
         */
        async syncFromCloud() {
            const fb = getFirebase() || (window.SmartXFirebaseReady ? await window.SmartXFirebaseReady.catch(() => null) : null);
            if (!fb) {
                lastCloudStatus = 'offline';
                return { connected: false, registrations: this.getAll(true).registrations };
            }

            try {
                const cloudRecords = await fb.fetchRegistrations();
                const localState = this.getAll(true).registrations;
                const wasAutoSeeded = localStorage.getItem(AUTO_SEEDED_KEY) === 'true';
                const wasCloudSynced = localStorage.getItem(CLOUD_SYNCED_KEY) === 'true';

                if (cloudRecords.length === 0 && !wasCloudSynced && !wasAutoSeeded && localState.length > 0) {
                    await fb.seedRegistrations(localState);
                    writeLocalCache(localState, { clearAutoSeeded: true, markCloudSynced: true });
                    lastCloudStatus = 'connected';
                    return {
                        connected: true,
                        uploadedLocal: localState.length,
                        registrations: localState,
                        totalCount: localState.length
                    };
                }

                const cleanCloud = applyCloudSnapshot(cloudRecords);
                lastCloudStatus = 'connected';
                return {
                    connected: true,
                    registrations: cleanCloud,
                    totalCount: cleanCloud.length
                };
            } catch (err) {
                console.warn('Firestore syncFromCloud failed:', err);
                lastCloudStatus = 'error';
                return {
                    connected: false,
                    error: err && err.message ? err.message : 'Firestore unavailable',
                    registrations: this.getAll(true).registrations
                };
            }
        },

        /**
         * Push all current registrations to Firebase Firestore
         */
        async pushAllToCloud(recordsOverride) {
            const fb = getFirebase() || (window.SmartXFirebaseReady ? await window.SmartXFirebaseReady.catch(() => null) : null);
            if (!fb) {
                return { success: false, count: 0, error: 'Firebase SDK is not initialized.' };
            }

            const list = deduplicate(Array.isArray(recordsOverride) ? recordsOverride : this.getAll(true).registrations);
            if (list.length === 0) {
                return { success: true, count: 0 };
            }

            try {
                await fb.seedRegistrations(list);
                writeLocalCache(list, { clearAutoSeeded: true, markCloudSynced: true });
                lastCloudStatus = 'connected';
                return { success: true, count: list.length, registrations: list };
            } catch (err) {
                console.warn('pushAllToCloud failed:', err);
                return {
                    success: false,
                    count: 0,
                    error: err && err.message ? err.message : 'Failed to write to Firestore.'
                };
            }
        },

        /**
         * Subscribe to live Firestore updates for real-time dashboard sync
         */
        subscribeCloud(onUpdate, onStatusChange) {
            const notifyStatus = (status, detail) => {
                lastCloudStatus = status;
                if (typeof onStatusChange === 'function') {
                    onStatusChange(status, detail);
                }
            };

            if (activeUnsubscribe) {
                try {
                    activeUnsubscribe();
                } catch (e) { }
                activeUnsubscribe = null;
            }

            notifyStatus('connecting');

            return runFirebaseTask((fb) => {
                activeUnsubscribe = fb.subscribeRegistrations(
                        async (cloudRecords) => {
                            const localState = this.getAll(true).registrations;
                            const wasAutoSeeded = localStorage.getItem(AUTO_SEEDED_KEY) === 'true';
                            const wasCloudSynced = localStorage.getItem(CLOUD_SYNCED_KEY) === 'true';

                            if (cloudRecords.length === 0 && !wasCloudSynced && !wasAutoSeeded && localState.length > 0) {
                                try {
                                    await fb.seedRegistrations(localState);
                                    writeLocalCache(localState, { clearAutoSeeded: true, markCloudSynced: true });
                                    notifyStatus('connected', fb.config && fb.config.projectId);
                                    if (typeof onUpdate === 'function') {
                                        onUpdate(localState);
                                    }
                                    return;
                                } catch (err) {
                                    notifyStatus('error', err && err.message ? err.message : 'Sync error');
                                    return;
                                }
                            }

                            const cleanCloud = applyCloudSnapshot(cloudRecords);
                            notifyStatus('connected', fb.config && fb.config.projectId);
                            if (typeof onUpdate === 'function') {
                                onUpdate(cleanCloud);
                            }
                        },
                            (error) => {
                                notifyStatus('error', error && error.message ? error.message : 'Sync error');
                            }
                );
                return activeUnsubscribe;
            });
        },

        getCloudStatus() {
            return lastCloudStatus;
        },

        /**
         * Check if a participant record already exists in the database
         */
        findExisting(candidate) {
            if (!candidate) return null;
            const { registrations } = this.getAll(false);
            return registrations.find(r => areDuplicates(r, candidate)) || null;
        },

        /**
         * Check whether a 12-digit UTR has already been used by another registration.
         */
        isUtrUsed(utrNumber, registrationId = '') {
            if (!/^\d{12}$/.test(String(utrNumber || '').trim())) return false;
            const { registrations } = this.getAll(false);
            return registrations.some(r =>
                String(r.utrNumber || '').trim() === String(utrNumber).trim() &&
                String(r.registrationId || '') !== String(registrationId || '')
            );
        },

        /**
         * Save or update a participant registration record.
         * Saves locally immediately and syncs to Firebase Firestore.
         */
        saveOrUpdate(record) {
            if (!record) return { success: false, error: 'No record provided' };

            const { registrations } = this.getAll(false);
            const matchIndex = registrations.findIndex(r => areDuplicates(r, record));

            let savedRecord = null;
            let isUpdate = false;

            if (matchIndex >= 0) {
                savedRecord = mergeRecords(registrations[matchIndex], record);
                registrations[matchIndex] = savedRecord;
                isUpdate = true;
            } else {
                savedRecord = toLocalRecord(record);
                registrations.unshift(savedRecord);
            }

            const utr = String(savedRecord.utrNumber || '').trim();
            const duplicateUtr = /^\d{12}$/.test(utr) && registrations.some(r =>
                r !== savedRecord &&
                String(r.utrNumber || '').trim() === utr &&
                String(r.registrationId || '') !== String(savedRecord.registrationId || '')
            );
            if (duplicateUtr) {
                savedRecord.status = 'Pending Verification';
                savedRecord.confirmedAt = undefined;
                savedRecord.verifiedAt = undefined;
                registrations[matchIndex >= 0 ? matchIndex : 0] = savedRecord;
            }

            const cleanList = deduplicate(registrations);
            try {
                writeLocalCache(cleanList, { clearAutoSeeded: true });
            } catch (err) {
                console.error('Error persisting registration:', err);
                return { success: false, error: err.message };
            }

            // Sync to Firebase Firestore
            runFirebaseTask((fb) => fb.upsertRegistration(savedRecord));

            return {
                success: true,
                isUpdate: isUpdate,
                record: savedRecord,
                totalCount: cleanList.length
            };
        },

        /**
         * Save or update a registration and await Firebase Firestore confirmation
         */
        async saveOrUpdateAsync(record) {
            const localResult = this.saveOrUpdate(record);
            if (!localResult || !localResult.success) {
                return { ...localResult, cloudSaved: false };
            }

            const fb = getFirebase() || (window.SmartXFirebaseReady ? await window.SmartXFirebaseReady.catch(() => null) : null);
            if (!fb) {
                return {
                    ...localResult,
                    cloudSaved: false,
                    cloudError: 'Firebase is not initialized.'
                };
            }

            try {
                await fb.upsertRegistration(localResult.record);
                localStorage.setItem(CLOUD_SYNCED_KEY, 'true');
                lastCloudStatus = 'connected';
                return { ...localResult, cloudSaved: true };
            } catch (err) {
                console.warn('Firestore saveOrUpdateAsync failed:', err);
                return {
                    ...localResult,
                    cloudSaved: false,
                    cloudError: err && err.message ? err.message : 'Firestore write failed'
                };
            }
        },

        /**
         * Clean and deduplicate the entire registration database locally and in Firestore.
         * Returns the number of duplicates removed.
         */
        cleanDatabase() {
            let list = [];
            try {
                const raw = localStorage.getItem(STORAGE_KEY);
                if (raw) {
                    list = JSON.parse(raw);
                }
            } catch (err) {
                list = [];
            }

            if (!Array.isArray(list) || list.length === 0) return 0;

            const initialCount = list.length;
            const cleaned = deduplicate(list);
            const removed = initialCount - cleaned.length;

            writeLocalCache(cleaned, { clearAutoSeeded: true });

            if (removed > 0) {
                runFirebaseTask((fb) => fb.replaceAllRegistrations(cleaned));
            }

            return removed;
        },

        /**
         * Verify payment and confirm a registration by ID
         */
        verifyPayment(registrationId) {
            const { registrations } = this.getAll(false);
            const idx = registrations.findIndex(r => r.registrationId === registrationId);
            if (idx === -1) return false;

            const utr = String(registrations[idx].utrNumber || '').trim();
            if (!/^\d{12}$/.test(utr)) return false;

            const duplicateUtr = registrations.some((r, otherIdx) =>
                otherIdx !== idx &&
                String(r.utrNumber || '').trim() === utr
            );
            if (duplicateUtr) return false;

            registrations[idx].status = 'Confirmed';
            registrations[idx].verifiedAt = new Date().toLocaleString();

            const updatedRecord = { ...registrations[idx] };
            const cleanList = deduplicate(registrations);
            writeLocalCache(cleanList, { clearAutoSeeded: true });

            runFirebaseTask((fb) => fb.upsertRegistration(updatedRecord));
            return true;
        },

        /**
         * Delete registration by ID or matching participant details.
         * Removes matching record locally and from Firebase Firestore.
         */
        deleteRegistration(identifier) {
            let list = [];
            try {
                const raw = localStorage.getItem(STORAGE_KEY);
                if (raw !== null) {
                    list = JSON.parse(raw) || [];
                }
            } catch (e) {
                list = [];
            }

            if (!Array.isArray(list) || list.length === 0) {
                return { success: false, removedCount: 0, remainingCount: 0 };
            }

            const initialLength = list.length;
            const targetId = typeof identifier === 'string' ? identifier.trim() : (identifier?.registrationId || '');
            const targetRecord = list.find(r => r && r.registrationId && r.registrationId.trim().toLowerCase() === targetId.toLowerCase());

            const removedIds = new Set();
            if (targetId) removedIds.add(targetId);

            const filtered = list.filter(r => {
                if (!r) return false;

                if (r.registrationId && targetId && r.registrationId.trim().toLowerCase() === targetId.toLowerCase()) {
                    removedIds.add(r.registrationId);
                    return false;
                }

                if (targetRecord && areDuplicates(r, targetRecord)) {
                    if (r.registrationId) removedIds.add(r.registrationId);
                    return false;
                }

                return true;
            });

            const removedCount = initialLength - filtered.length;
            writeLocalCache(filtered, { clearAutoSeeded: true });

            // Delete from Firebase Firestore
            runFirebaseTask(async (fb) => {
                for (const id of removedIds) {
                    await fb.deleteRegistration(id);
                }
            });

            return {
                success: removedCount > 0,
                removedCount: removedCount,
                remainingCount: filtered.length
            };
        },

        /**
         * Clear all registrations locally and in Firebase Firestore
         */
        clearAll() {
            writeLocalCache([], { clearAutoSeeded: true, markCloudSynced: true });
            runFirebaseTask((fb) => fb.clearAllRegistrations());
            return true;
        },

        /**
         * Seed sample verified records locally and in Firebase Firestore
         */
        seedSampleData() {
            const samples = getSampleRecords();
            writeLocalCache(samples, { clearAutoSeeded: true });
            runFirebaseTask((fb) => fb.seedRegistrations(samples));
            return samples;
        },

        /**
         * Utility deduplicate function
         */
        deduplicate(list) {
            return deduplicate(list);
        },

        // ====================================================
        // AUTHENTICATION & SECURITY MANAGEMENT
        // ====================================================
        getStoredPassword() {
            return localStorage.getItem(PASS_KEY) || 'smartx8@2026';
        },

        setStoredPassword(newPassword) {
            if (!newPassword || newPassword.length < 6) return false;
            localStorage.setItem(PASS_KEY, newPassword);
            runFirebaseTask((fb) => fb.setAdminPassword(newPassword));
            return true;
        },

        async syncPasswordFromCloud(timeoutMs = 1200) {
            const fb = getFirebase();
            if (!fb) return null;
            try {
                const cloudPass = await Promise.race([
                    fb.getAdminPassword(),
                    new Promise((resolve) => setTimeout(() => resolve(null), timeoutMs))
                ]);
                if (cloudPass && cloudPass.length >= 6) {
                    localStorage.setItem(PASS_KEY, cloudPass);
                    return cloudPass;
                }
            } catch (err) {
                console.warn('Could not sync admin password from Firestore:', err);
            }
            return null;
        },

        validatePassword(password) {
            const stored = this.getStoredPassword();
            const allowed = [stored, ...DEFAULT_PASSWORDS].filter(Boolean);
            return allowed.includes(password);
        },

        validateLogin(username, password) {
            const u = (username || '').trim().toLowerCase();
            const p = (password || '');
            const validUsers = DEFAULT_ADMIN_USERS;
            return validUsers.includes(u) && this.validatePassword(p);
        },

        isAuthenticated() {
            try {
                if (sessionStorage.getItem(AUTH_KEY) === 'true') {
                    return true;
                }
            } catch (e) { }

            try {
                const rawSession = localStorage.getItem(AUTH_SESSION_KEY);
                if (!rawSession) return false;
                const parsed = JSON.parse(rawSession);
                if (parsed && parsed.authenticated === true && Number(parsed.expiresAt) > Date.now()) {
                    try {
                        sessionStorage.setItem(AUTH_KEY, 'true');
                    } catch (e) { }
                    return true;
                }
                localStorage.removeItem(AUTH_SESSION_KEY);
            } catch (e) { }

            return false;
        },

        setAuthenticated(status) {
            if (status) {
                try {
                    sessionStorage.setItem(AUTH_KEY, 'true');
                } catch (e) { }
                try {
                    localStorage.setItem(AUTH_SESSION_KEY, JSON.stringify({
                        authenticated: true,
                        expiresAt: Date.now() + AUTH_SESSION_TTL_MS
                    }));
                } catch (e) { }
            } else {
                try {
                    sessionStorage.removeItem(AUTH_KEY);
                } catch (e) { }
                try {
                    localStorage.removeItem(AUTH_SESSION_KEY);
                } catch (e) { }
            }
        },

        logout() {
            this.setAuthenticated(false);
            window.location.replace('admin-login.html');
        }
    };

    // Sync admin password from Firestore when Firebase initializes
    runFirebaseTask(async (fb) => {
        try {
            const cloudPass = await fb.getAdminPassword();
            if (cloudPass && cloudPass.length >= 6) {
                localStorage.setItem(PASS_KEY, cloudPass);
            }
        } catch (err) {
            // Ignore if settings collection isn't readable
        }
    });

    // Export to global scope
    window.SmartXBackend = SmartXBackend;

})(window);
