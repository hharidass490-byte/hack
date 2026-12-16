/**
 * SMART X 8 - Firebase Initialization & Cloud Firestore Bridge
 * Project: smartx8-2027
 */

import { initializeApp } from "https://www.gstatic.com/firebasejs/13.5.0/firebase-app.js";
import {
    getFirestore,
    collection,
    doc,
    getDoc,
    getDocs,
    setDoc,
    deleteDoc,
    onSnapshot,
    writeBatch,
    serverTimestamp
} from "https://www.gstatic.com/firebasejs/13.5.0/firebase-firestore.js";

// Your web app's Firebase configuration
const firebaseConfig = {
    apiKey: "AIzaSyCxRaHF5_rs-xyFgUfR9FbvUkHUy3rC3yM",
    authDomain: "smartx8-2027.firebaseapp.com",
    projectId: "smartx8-2027",
    storageBucket: "smartx8-2027.firebasestorage.app",
    messagingSenderId: "1020721990337",
    appId: "1:1020721990337:web:6ffa457641309e66d8e240"
};

// Initialize Firebase
const app = initializeApp(firebaseConfig);
const db = getFirestore(app);

const REGISTRATIONS_COLLECTION = "registrations";
const SETTINGS_COLLECTION = "settings";
const ADMIN_SETTINGS_DOC = "admin";

/**
 * Remove undefined fields because Firestore rejects undefined values
 */
function sanitizeRecord(record) {
    const clean = {};
    if (!record || typeof record !== "object") return clean;
    for (const [key, value] of Object.entries(record)) {
        if (value !== undefined) {
            clean[key] = value;
        }
    }
    return clean;
}

function getDocId(recordOrId) {
    const rawId = typeof recordOrId === "string"
        ? recordOrId
        : (recordOrId && recordOrId.registrationId);
    if (!rawId) {
        return "SMARTX8-REG-" + Date.now();
    }
    return String(rawId).trim().replace(/[\/\\#?\[\]]/g, "_");
}

const SmartXFirebase = {
    app,
    db,
    config: firebaseConfig,
    isReady: true,

    async fetchRegistrations() {
        const snapshot = await getDocs(collection(db, REGISTRATIONS_COLLECTION));
        const list = [];
        snapshot.forEach((docSnap) => {
            const data = docSnap.data();
            if (data) {
                list.push({
                    ...data,
                    registrationId: data.registrationId || docSnap.id
                });
            }
        });
        return list;
    },

    async upsertRegistration(record) {
        if (!record) return null;
        const docId = getDocId(record);
        const payload = sanitizeRecord({
            ...record,
            registrationId: record.registrationId || docId,
            lastUpdatedAt: new Date().toISOString(),
            updatedAt: serverTimestamp()
        });
        await setDoc(doc(db, REGISTRATIONS_COLLECTION, docId), payload, { merge: true });
        return docId;
    },

    async deleteRegistration(regId) {
        if (!regId) return false;
        const docId = getDocId(regId);
        await deleteDoc(doc(db, REGISTRATIONS_COLLECTION, docId));
        return true;
    },

    async clearAllRegistrations() {
        const snapshot = await getDocs(collection(db, REGISTRATIONS_COLLECTION));
        if (snapshot.empty) return 0;
        const batch = writeBatch(db);
        let count = 0;
        snapshot.forEach((docSnap) => {
            batch.delete(docSnap.ref);
            count++;
        });
        await batch.commit();
        return count;
    },

    async seedRegistrations(records) {
        if (!Array.isArray(records) || records.length === 0) return 0;
        const batch = writeBatch(db);
        for (const record of records) {
            const docId = getDocId(record);
            const payload = sanitizeRecord({
                ...record,
                registrationId: record.registrationId || docId,
                lastUpdatedAt: new Date().toISOString(),
                updatedAt: serverTimestamp()
            });
            batch.set(doc(db, REGISTRATIONS_COLLECTION, docId), payload, { merge: true });
        }
        await batch.commit();
        return records.length;
    },

    async replaceAllRegistrations(records) {
        const snapshot = await getDocs(collection(db, REGISTRATIONS_COLLECTION));
        const batch = writeBatch(db);
        const keepIds = new Set((records || []).map((r) => getDocId(r)));

        snapshot.forEach((docSnap) => {
            if (!keepIds.has(docSnap.id)) {
                batch.delete(docSnap.ref);
            }
        });

        for (const record of (records || [])) {
            const docId = getDocId(record);
            const payload = sanitizeRecord({
                ...record,
                registrationId: record.registrationId || docId,
                lastUpdatedAt: new Date().toISOString(),
                updatedAt: serverTimestamp()
            });
            batch.set(doc(db, REGISTRATIONS_COLLECTION, docId), payload, { merge: true });
        }

        await batch.commit();
        return (records || []).length;
    },

    subscribeRegistrations(onUpdate, onError) {
        return onSnapshot(
            collection(db, REGISTRATIONS_COLLECTION),
            (snapshot) => {
                const list = [];
                snapshot.forEach((docSnap) => {
                    const data = docSnap.data();
                    if (data) {
                        list.push({
                            ...data,
                            registrationId: data.registrationId || docSnap.id
                        });
                    }
                });
                if (typeof onUpdate === "function") {
                    onUpdate(list);
                }
            },
            (error) => {
                console.warn("Firestore snapshot listener error:", error);
                if (typeof onError === "function") {
                    onError(error);
                }
            }
        );
    },

    async getAdminPassword() {
        const docSnap = await getDoc(doc(db, SETTINGS_COLLECTION, ADMIN_SETTINGS_DOC));
        if (docSnap.exists()) {
            const data = docSnap.data();
            return data && data.password ? data.password : null;
        }
        return null;
    },

    async setAdminPassword(newPassword) {
        await setDoc(
            doc(db, SETTINGS_COLLECTION, ADMIN_SETTINGS_DOC),
            {
                password: newPassword,
                updatedAt: serverTimestamp()
            },
            { merge: true }
        );
        return true;
    }
};

window.SmartXFirebase = SmartXFirebase;
window.SmartXFirebaseReady = Promise.resolve(SmartXFirebase);
window.dispatchEvent(new CustomEvent("smartx-firebase-ready", { detail: SmartXFirebase }));
