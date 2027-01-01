// \0rolldown/runtime.js
var e = (e, t) => () => (t || (e((t = { exports: {} }).exports, t, t.exports), e = null), t.exports), t = /* @__PURE__ */ e(((e) => {
	var t = Symbol.for("react.transitional.element"), n = Symbol.for("react.portal"), r = Symbol.for("react.fragment"), i = Symbol.for("react.strict_mode"), a = Symbol.for("react.profiler"), o = Symbol.for("react.consumer"), s = Symbol.for("react.context"), c = Symbol.for("react.forward_ref"), l = Symbol.for("react.suspense"), u = Symbol.for("react.memo"), d = Symbol.for("react.lazy"), f = Symbol.for("react.activity"), p = Symbol.for("react.view_transition"), m = Symbol.iterator, h = {
		isMounted: function() {
			return !1;
		},
		enqueueForceUpdate: function() {},
		enqueueReplaceState: function() {},
		enqueueSetState: function() {}
	}, g = Object.assign, _ = {};
	function v(e, t, n) {
		this.props = e, this.context = t, this.refs = _, this.updater = n || h;
	}
	v.prototype.isReactComponent = {}, v.prototype.setState = function(e, t) {
		if (typeof e != "object" && typeof e != "function" && e != null) throw Error("takes an object of state variables to update or a function which returns an object of state variables.");
		this.updater.enqueueSetState(this, e, t, "setState");
	}, v.prototype.forceUpdate = function(e) {
		this.updater.enqueueForceUpdate(this, e, "forceUpdate");
	};
	function y() {}
	y.prototype = v.prototype;
	function b(e, t, n) {
		this.props = e, this.context = t, this.refs = _, this.updater = n || h;
	}
	var x = b.prototype = new y();
	x.constructor = b, g(x, v.prototype), x.isPureReactComponent = !0;
	var S = Array.isArray;
	function C() {}
	var w = {
		H: null,
		A: null,
		T: null,
		S: null
	}, T = Object.prototype.hasOwnProperty;
	function E(e, n, r) {
		var i = r.ref;
		return {
			$$typeof: t,
			type: e,
			key: n,
			ref: i === void 0 ? null : i,
			props: r
		};
	}
	function D(e) {
		return typeof e == "object" && !!e && e.$$typeof === t;
	}
	var O = /\/+/g;
	function ee(e, t) {
		return typeof e == "object" && e && e.key != null ? function(e) {
			var t = {
				"=": "=0",
				":": "=2"
			};
			return "$" + e.replace(/[=:]/g, function(e) {
				return t[e];
			});
		}("" + e.key) : t.toString(36);
	}
	function k(e) {
		switch (e.status) {
			case "fulfilled": return e.value;
			case "rejected": throw e.reason;
			default: switch (typeof e.status == "string" ? e.then(C, C) : (e.status = "pending", e.then(function(t) {
				e.status === "pending" && (e.status = "fulfilled", e.value = t);
			}, function(t) {
				e.status === "pending" && (e.status = "rejected", e.reason = t);
			})), e.status) {
				case "fulfilled": return e.value;
				case "rejected": throw e.reason;
			}
		}
		throw e;
	}
	function A(e, r, i, a, o) {
		var s = typeof e;
		(s === "undefined" || s === "boolean") && (e = null);
		var c = !1;
		if (e === null) c = !0;
		else switch (s) {
			case "bigint":
			case "string":
			case "number":
				c = !0;
				break;
			case "object": switch (e.$$typeof) {
				case t:
				case n:
					c = !0;
					break;
				case d: return c = e._init, A(c(e._payload), r, i, a, o);
			}
		}
		if (c) return o = o(e), c = a === "" ? "." + ee(e, 0) : a, S(o) ? (i = "", c != null && (i = c.replace(O, "$&/") + "/"), A(o, r, i, "", function(e) {
			return e;
		})) : o != null && (D(o) && (o = function(e, t) {
			return E(e.type, t, e.props);
		}(o, i + (o.key == null || e && e.key === o.key ? "" : ("" + o.key).replace(O, "$&/") + "/") + c)), r.push(o)), 1;
		c = 0;
		var l = a === "" ? "." : a + ":";
		if (S(e)) for (var u = 0; u < e.length; u++) a = e[u], s = l + ee(a, u), c += A(a, r, i, s, o);
		else if (typeof (u = function(e) {
			return typeof e != "object" || !e ? null : typeof (e = m && e[m] || e["@@iterator"]) == "function" ? e : null;
		}(e)) == "function") for (e = u.call(e), u = 0; !(a = e.next()).done;) a = a.value, s = l + ee(a, u++), c += A(a, r, i, s, o);
		else if (s === "object") {
			if (typeof e.then == "function") return A(k(e), r, i, a, o);
			throw r = String(e), Error("Objects are not valid as a React child (found: " + (r === "[object Object]" ? "object with keys {" + Object.keys(e).join(", ") + "}" : r) + "). If you meant to render a collection of children, use an array instead.");
		}
		return c;
	}
	function j(e, t, n) {
		if (e == null) return e;
		var r = [], i = 0;
		return A(e, r, "", "", function(e) {
			return t.call(n, e, i++);
		}), r;
	}
	function te(e) {
		if (e._status === -1) {
			var t = (0, e._result)();
			t.then(function(n) {
				(e._status === 0 || e._status === -1) && (e._status = 1, e._result = n, t.status === void 0 && (t.status = "fulfilled", t.value = n));
			}, function(n) {
				(e._status === 0 || e._status === -1) && (e._status = 2, e._result = n, t.status === void 0 && (t.status = "rejected", t.reason = n));
			}), e._status === -1 && (e._status = 0, e._result = t);
		}
		if (e._status === 1) return e._result.default;
		throw e._result;
	}
	var M = typeof reportError == "function" ? reportError : function(e) {
		if (typeof window == "object" && typeof window.ErrorEvent == "function") {
			var t = new window.ErrorEvent("error", {
				bubbles: !0,
				cancelable: !0,
				message: typeof e == "object" && e && typeof e.message == "string" ? String(e.message) : String(e),
				error: e
			});
			if (!window.dispatchEvent(t)) return;
		} else if (typeof process == "object" && typeof process.emit == "function") {
			process.emit("uncaughtException", e);
			return;
		}
		console.error(e);
	};
	function ne(e) {
		var t = w.T, n = {};
		n.types = t === null ? null : t.types, w.T = n;
		try {
			var r = e(), i = w.S;
			i !== null && i(n, r), typeof r == "object" && r && typeof r.then == "function" && r.then(C, M);
		} catch (e) {
			M(e);
		} finally {
			t !== null && n.types !== null && (t.types = n.types), w.T = t;
		}
	}
	function N(e) {
		var t = w.T;
		if (t !== null) {
			var n = t.types;
			n === null ? t.types = [e] : n.indexOf(e) === -1 && n.push(e);
		} else ne(N.bind(null, e));
	}
	var P = {
		map: j,
		forEach: function(e, t, n) {
			j(e, function() {
				t.apply(this, arguments);
			}, n);
		},
		count: function(e) {
			var t = 0;
			return j(e, function() {
				t++;
			}), t;
		},
		toArray: function(e) {
			return j(e, function(e) {
				return e;
			}) || [];
		},
		only: function(e) {
			if (!D(e)) throw Error("React.Children.only expected to receive a single React element child.");
			return e;
		}
	};
	e.Activity = f, e.Children = P, e.Component = v, e.Fragment = r, e.Profiler = a, e.PureComponent = b, e.StrictMode = i, e.Suspense = l, e.ViewTransition = p, e.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE = w, e.__COMPILER_RUNTIME = {
		__proto__: null,
		c: function(e) {
			return w.H.useMemoCache(e);
		}
	}, e.addTransitionType = N, e.cache = function(e) {
		return function() {
			return e.apply(null, arguments);
		};
	}, e.cacheSignal = function() {
		return null;
	}, e.cloneElement = function(e, t, n) {
		if (e == null) throw Error("The argument must be a React element, but you passed " + e + ".");
		var r = g({}, e.props), i = e.key;
		if (t != null) for (a in t.key !== void 0 && (i = "" + t.key), t) !T.call(t, a) || a === "key" || a === "__self" || a === "__source" || a === "ref" && t.ref === void 0 || (r[a] = t[a]);
		var a = arguments.length - 2;
		if (a === 1) r.children = n;
		else if (1 < a) {
			for (var o = Array(a), s = 0; s < a; s++) o[s] = arguments[s + 2];
			r.children = o;
		}
		return E(e.type, i, r);
	}, e.createContext = function(e) {
		return e = {
			$$typeof: s,
			_currentValue: e,
			_currentValue2: e,
			_threadCount: 0,
			Provider: null,
			Consumer: null
		}, e.Provider = e, e.Consumer = {
			$$typeof: o,
			_context: e
		}, e;
	}, e.createElement = function(e, t, n) {
		var r, i = {}, a = null;
		if (t != null) for (r in t.key !== void 0 && (a = "" + t.key), t) T.call(t, r) && r !== "key" && r !== "__self" && r !== "__source" && (i[r] = t[r]);
		var o = arguments.length - 2;
		if (o === 1) i.children = n;
		else if (1 < o) {
			for (var s = Array(o), c = 0; c < o; c++) s[c] = arguments[c + 2];
			i.children = s;
		}
		if (e && e.defaultProps) for (r in o = e.defaultProps) i[r] === void 0 && (i[r] = o[r]);
		return E(e, a, i);
	}, e.createRef = function() {
		return { current: null };
	}, e.forwardRef = function(e) {
		return {
			$$typeof: c,
			render: e
		};
	}, e.isValidElement = D, e.lazy = function(e) {
		return {
			$$typeof: d,
			_payload: {
				_status: -1,
				_result: e
			},
			_init: te
		};
	}, e.memo = function(e, t) {
		return {
			$$typeof: u,
			type: e,
			compare: t === void 0 ? null : t
		};
	}, e.startTransition = ne, e.unstable_useCacheRefresh = function() {
		return w.H.useCacheRefresh();
	}, e.use = function(e) {
		return w.H.use(e);
	}, e.useActionState = function(e, t, n) {
		return w.H.useActionState(e, t, n);
	}, e.useCallback = function(e, t) {
		return w.H.useCallback(e, t);
	}, e.useContext = function(e) {
		return w.H.useContext(e);
	}, e.useDebugValue = function() {}, e.useDeferredValue = function(e, t) {
		return w.H.useDeferredValue(e, t);
	}, e.useEffect = function(e, t) {
		return w.H.useEffect(e, t);
	}, e.useEffectEvent = function(e) {
		return w.H.useEffectEvent(e);
	}, e.useId = function() {
		return w.H.useId();
	}, e.useImperativeHandle = function(e, t, n) {
		return w.H.useImperativeHandle(e, t, n);
	}, e.useInsertionEffect = function(e, t) {
		return w.H.useInsertionEffect(e, t);
	}, e.useLayoutEffect = function(e, t) {
		return w.H.useLayoutEffect(e, t);
	}, e.useMemo = function(e, t) {
		return w.H.useMemo(e, t);
	}, e.useOptimistic = function(e, t) {
		return w.H.useOptimistic(e, t);
	}, e.useReducer = function(e, t, n) {
		return w.H.useReducer(e, t, n);
	}, e.useRef = function(e) {
		return w.H.useRef(e);
	}, e.useState = function(e) {
		return w.H.useState(e);
	}, e.useSyncExternalStore = function(e, t, n) {
		return w.H.useSyncExternalStore(e, t, n);
	}, e.useTransition = function() {
		return w.H.useTransition();
	}, e.version = "19.3.1";
})), n = /* @__PURE__ */ e(((e, n) => {
	n.exports = t();
})), r = n();
function i(e, t) {
	if (!e.startsWith("/") || e.startsWith("//") || /[\\\u0000-\u001f\u007f?#]/u.test(e)) throw Error("Invalid console path");
	let n = e.length;
	for (; t && n > 0 && e[n - 1] === "/";) --n;
	let r = e.slice(0, n);
	return !r || r === "/" ? [] : r.slice(1).split("/").map((e) => {
		let n = decodeURIComponent(e);
		if (t && !e || n === "." || n === ".." || /[\u0000-\u001f\u007f]/u.test(n) || t && /[/\\]/u.test(n)) throw Error("Invalid console path");
		return encodeURIComponent(n);
	});
}
function a(e, t) {
	let n = t.indexOf("?"), r = n < 0 ? t : t.slice(0, n), a = n < 0 ? "" : t.slice(n);
	if (/[#\u0000-\u001f\u007f]/u.test(a)) throw Error("Invalid console query");
	let o = e ? i(e, !0) : [], s = i(r, !1), c = r === "/" && o.length ? "/" : "";
	return `/${[...o, ...s].join("/")}${c}${a}`;
}
function o(e, t) {
	let n = new URLSearchParams({ tail: String(e) });
	return t != null && n.set("driver_uid", t), n;
}
function s(e, t) {
	return a(e.basePath, `/webserver/logs/${encodeURIComponent(t.namespace ?? "")}/${encodeURIComponent(t.app_id)}?${o(1e3, t.driver_uid)}`);
}
function c(e, t) {
	let { namespace: n, app_id: r, driver_pod: i, driver_uid: o } = t, s = new URLSearchParams({
		namespace: n,
		app_id: r,
		driver_pod: i,
		driver_uid: o
	});
	return a(e.basePath, `/webserver/run?${s}`);
}
function l(e) {
	return e == null ? {} : { "X-Spark-Driver-Uid": e };
}
function u(e) {
	let t = AbortSignal.timeout(2e4);
	return e ? AbortSignal.any([e, t]) : t;
}
function d(e) {
	return e instanceof Error ? e.message : "Something went wrong. Please try again.";
}
var f = class extends Error {
	status;
	constructor(e, t) {
		super(e), this.status = t;
	}
};
async function p(e) {
	if (e.ok) return e;
	let t = `The request failed (${e.status}). Please try again.`, n = await e.text();
	try {
		let e = JSON.parse(n);
		t = (typeof e.detail == "string" ? e.detail : e.detail?.message) || e.message || e.error?.message || t;
	} catch {
		n && !n.trimStart().startsWith("<") && (t = n.slice(0, 500));
	}
	throw new f(t, e.status);
}
function m(e) {
	let t = (t) => a(e.basePath, t);
	return {
		async runsConfig(e) {
			return (await p(await fetch(t("/runs/v1/config"), {
				signal: u(e),
				cache: "no-store",
				credentials: "same-origin"
			}))).json();
		},
		async listRuns({ namespace: e, status: n, presence: r, q: i, from: a, to: o, limit: s, cursor: c, signal: l }) {
			let d = new URLSearchParams({
				namespace: e,
				limit: String(s)
			});
			return n && d.set("status", n), r && d.set("presence", r), i && d.set("q", i), a && d.set("from", a), o && d.set("to", o), c && d.set("cursor", c), (await p(await fetch(t(`/runs/v1?${d}`), {
				signal: u(l),
				cache: "no-store",
				credentials: "same-origin"
			}))).json();
		},
		async diagnoseApp(e, n) {
			return h(await p(await fetch(t(`/webserver/api/apps/${encodeURIComponent(e.namespace ?? "")}/pods/${encodeURIComponent(e.driver_pod ?? "")}/diagnostics`), {
				signal: n,
				headers: l(e.driver_uid),
				credentials: "same-origin",
				cache: "no-store"
			})), e);
		},
		async listApps({ namespace: e, limit: n, cursor: r, signal: i }) {
			let a = new URLSearchParams({
				namespace: e,
				limit: String(n)
			});
			return r && a.set("continue_from", r), (await p(await fetch(t(`/webserver/api/apps?${a}`), {
				signal: i,
				credentials: "same-origin"
			}))).json();
		},
		async listHistory({ signal: e }) {
			return (await (await p(await fetch(t("/webserver/api/history"), {
				signal: e,
				credentials: "same-origin"
			}))).json()).items;
		},
		async killApp(e, n, r) {
			await p(await fetch(t(`/app/${encodeURIComponent(e)}/${encodeURIComponent(n)}`), {
				method: "PATCH",
				headers: l(r),
				credentials: "same-origin"
			}));
		},
		async deleteApp(e, n, r) {
			await p(await fetch(t(`/app/${encodeURIComponent(e)}/${encodeURIComponent(n)}`), {
				method: "DELETE",
				headers: l(r),
				credentials: "same-origin"
			}));
		},
		openLogs(e, n, r, i) {
			let a = new URL(t(`/webserver/ws/logs/${encodeURIComponent(e)}/${encodeURIComponent(n)}?${o(r, i)}`), window.location.origin);
			return a.protocol = a.protocol === "https:" ? "wss:" : "ws:", new WebSocket(a);
		}
	};
}
async function h(e, t) {
	let { application: n, diagnosis: r, incident: i } = await e.json(), a = !t.driver_logs && t.app_id === t.driver_pod;
	if (n?.source !== "kubernetes" || t.driver_uid && n.driver_uid !== t.driver_uid || n.created_at !== t.created_at || n.app_id !== t.app_id || n.driver_logs !== t.driver_logs || n.namespace !== t.namespace || n.driver_pod !== t.driver_pod || !r?.app_id || !a && r.app_id !== t.app_id || r.namespace !== t.namespace || r.driver_pod !== t.driver_pod) throw Error("Diagnostics belong to a different driver. Refresh the application snapshot and try again.");
	return {
		...r,
		incident: t.driver_uid && i?.driver_phase === n.status ? i : void 0
	};
}
function g(e, t) {
	let n = /* @__PURE__ */ new Map();
	for (let t of e) {
		let e = JSON.stringify([
			t.app_id,
			t.namespace,
			t.driver_pod,
			t.driver_uid
		]);
		n.set(e, {
			...t,
			rowKey: e,
			sharedId: !1
		});
	}
	let r = /* @__PURE__ */ new Map();
	for (let e of n.values()) {
		let t = r.get(e.app_id);
		t && (t.sharedId = !0, e.sharedId = !0), r.set(e.app_id, e);
	}
	for (let e of t) {
		let t = r.get(e.app_id);
		if (t) {
			t.sharedId || (t.spark_history_proxy = !0);
			continue;
		}
		let i = JSON.stringify([e.app_id]);
		n.set(i, {
			...e,
			rowKey: i,
			sharedId: !1,
			source: "history",
			namespace: null,
			driver_logs: !1,
			spark_ui_proxy: !1
		});
	}
	return [...n.values()];
}
function _(e) {
	return !e.sharedId && e.source === "kubernetes" && e.driver_logs && !!e.namespace;
}
// src/useApplicationWatch.ts
function v(e, t) {
	let n = new Map(e.map((e) => [e.app_id, e])), r = new Set(e.map((e) => e.driver_uid));
	return n.size !== e.length || r.size !== e.length || e.some((e) => !e.driver_uid || e.namespace !== t) ? null : {
		rows: n,
		apply(i) {
			let { type: a, app: o } = JSON.parse(i);
			if (o.source !== "kubernetes" || o.namespace !== t || !o.driver_uid || !o.driver_pod || !o.app_id || typeof o.status != "string" || typeof o.driver_logs != "boolean") return !1;
			let s = n.get(o.app_id);
			if (a === "ADDED") {
				if (s || r.has(o.driver_uid) || n.size >= e.length + 50) return !1;
				r.add(o.driver_uid);
			} else {
				if (s?.driver_uid !== o.driver_uid || s.driver_pod !== o.driver_pod) return !1;
				if (a === "DELETED") return r.delete(o.driver_uid), n.delete(o.app_id);
				if (a !== "MODIFIED") return !1;
			}
			return n.set(o.app_id, o), !0;
		}
	};
}
function y({ config: e, snapshot: t, enabled: n, paused: i, reload: o, invalidate: s, publish: c }) {
	let { basePath: l, namespace: u } = e, d = r.useRef(!1), f = r.useRef(0), p = r.useRef(null), [m, h] = r.useState(!document.hidden), [g, _] = r.useState(null), y = e.watchEnabled && !e.embedded && n;
	r.useEffect(() => {
		if (!y) return;
		let e = () => h(!document.hidden);
		return e(), document.addEventListener("visibilitychange", e), () => document.removeEventListener("visibilitychange", e);
	}, [y]);
	let b = r.useRef({
		paused: i,
		invalidate: s,
		publish: c
	});
	return r.useLayoutEffect(() => {
		b.current = {
			paused: i,
			invalidate: s,
			publish: c
		};
	}), r.useEffect(() => {
		g && !i && m && (_(null), g.aborted || o());
	}, [
		g,
		i,
		m,
		o
	]), r.useEffect(() => {
		if (!y || !t || t.signal.aborted || !window.EventSource || Date.now() < f.current) return;
		let { signal: e, items: n, version: r } = t;
		function i() {
			b.current.invalidate(), _(e);
		}
		if (!m || p.current === e) {
			i();
			return;
		}
		let o = v(n, u);
		if (!o) return;
		p.current = e;
		let s = new URLSearchParams({
			namespace: u,
			resource_version: r
		}), c = Date.now(), h;
		try {
			h = new EventSource(a(l, `/webserver/api/apps/watch?${s}`));
		} catch {
			f.current = Date.now() + 6e4;
			return;
		}
		d.current = !0;
		let g = !1, x;
		function S() {
			g = !0, d.current = !1, h.close(), window.clearTimeout(x), window.clearTimeout(w);
		}
		function C(t) {
			g || e.aborted || (S(), (t || Date.now() - c < 5e3) && (f.current = Date.now() + 6e4), i());
		}
		let w = window.setTimeout(() => C(!0), 7e4);
		h.onerror = () => C(!0), h.addEventListener("fallback", () => C(!0)), h.addEventListener("reset", () => C(!1));
		function T() {
			return g || e.aborted ? !0 : b.current.paused ? (S(), i(), !0) : !1;
		}
		return h.onmessage = ({ data: e }) => {
			if (!T()) {
				try {
					if (!o.apply(e)) return C(!0);
				} catch {
					return C(!0);
				}
				x ??= window.setTimeout(() => {
					x = void 0, T() || b.current.publish([...o.rows.values()]);
				}, 100);
			}
		}, S;
	}, [
		y,
		m,
		t,
		u,
		l
	]), d;
}
// node_modules/react/cjs/react-jsx-runtime.production.js
var b = /* @__PURE__ */ e(((e) => {
	var t = Symbol.for("react.transitional.element");
	function n(e, n, r) {
		var i = null;
		if (r !== void 0 && (i = "" + r), n.key !== void 0 && (i = "" + n.key), "key" in n) for (var a in r = {}, n) a !== "key" && (r[a] = n[a]);
		else r = n;
		return n = r.ref, {
			$$typeof: t,
			type: e,
			key: i,
			ref: n === void 0 ? null : n,
			props: r
		};
	}
	e.Fragment = Symbol.for("react.fragment"), e.jsx = n, e.jsxs = n;
})), x = (/* @__PURE__ */ e(((e, t) => {
	t.exports = b();
})))(), S = /* @__PURE__ */ new Set(), C, w = Date.now();
function T() {
	w = Date.now();
	for (let e of S) e();
}
function E() {
	window.clearInterval(C), document.hidden || (T(), C = window.setInterval(T, 1e3));
}
function D(e) {
	return S.add(e), S.size === 1 && (document.addEventListener("visibilitychange", E), E()), () => {
		S.delete(e), S.size || (window.clearInterval(C), document.removeEventListener("visibilitychange", E));
	};
}
function O() {
	return r.useSyncExternalStore(D, () => w);
}
function ee(e, t) {
	let n = Math.floor((t - e) / 1e3);
	if (!Number.isFinite(n) || n < 0) return "—";
	let r = Math.floor(n / 3600), i = Math.floor(n / 60) % 60, a = n % 60;
	return `${r ? r + "h " : ""}${r || i ? i + "m " : ""}${a}s`;
}
function k({ start: e }) {
	return /* @__PURE__ */ x.jsx(x.Fragment, { children: ee(e, O()) });
}
function A({ app: e }) {
	let t = Date.parse(e.started_at ?? "");
	return Number.isFinite(t) ? e.finished_at ? /* @__PURE__ */ x.jsx(x.Fragment, { children: ee(t, Date.parse(e.finished_at)) }) : e.status === "Running" ? /* @__PURE__ */ x.jsx(k, { start: t }) : /* @__PURE__ */ x.jsx(x.Fragment, { children: "—" }) : /* @__PURE__ */ x.jsx(x.Fragment, { children: "—" });
}
// src/SnapshotAge.tsx
function j({ fetchedAt: e, label: t }) {
	let n = O();
	if (!e) return /* @__PURE__ */ x.jsxs("span", { children: [t, ": no successful fetch yet."] });
	let r = Math.max(0, Math.floor((n - e.getTime()) / 1e3));
	return /* @__PURE__ */ x.jsxs("span", { children: [
		t,
		" fetched",
		" ",
		/* @__PURE__ */ x.jsxs("time", {
			dateTime: e.toISOString(),
			title: e.toLocaleString(),
			"aria-label": `${e.toLocaleString()} (${r}s ago)`,
			children: [r, "s ago"]
		}),
		"."
	] });
}
// src/icons.tsx
var te = {
	grid: "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
	search: "M21 21l-5-5 M18 10a8 8 0 1 1-16 0 8 8 0 0 1 16 0",
	refresh: "M20 7v5h-5 M4 17v-5h5 M5.5 7a7 7 0 0 1 11.6-2L20 8 M4 16l2.9 3A7 7 0 0 0 18.5 17",
	arrow: "M5 12h14 M14 7l5 5-5 5",
	back: "M19 12H5 M10 7l-5 5 5 5",
	logs: "M5 3h14v18H5z M8 7h8 M8 11h8 M8 15h5",
	external: "M14 3h7v7 M21 3l-11 11 M11 3H4a1 1 0 0 0-1 1v16a1 1 0 0 0 1 1h16a1 1 0 0 0 1-1v-7",
	close: "M6 6l12 12 M18 6L6 18",
	download: "M12 3v12 M7 10l5 5 5-5 M4 16v5h16v-5",
	copy: "M8 8h13v13H8z M16 8V3H3v13h5",
	pause: "M8 5v14 M16 5v14",
	play: "M7 4l14 8-14 8z",
	check: "M5 12l4 4L19 6",
	alert: "M12 3L2 21h20L12 3z M12 9v5 M12 17h.01",
	trash: "M3 6h18 M9 6V3h6v3 M5 6l1 15h12l1-15 M10 10v7 M14 10v7",
	stop: "M6 6h12v12H6z",
	clock: "M12 8v4l3 2 M22 12a10 10 0 1 1-20 0 10 10 0 0 1 20 0",
	layers: "M12 3L2 8l10 5 10-5-10-5z M2 12l10 5 10-5 M2 16l10 5 10-5",
	terminal: "M4 5h16v14H4z M7 9l3 3-3 3 M13 15h4"
};
function M({ name: e, className: t, style: n }) {
	return /* @__PURE__ */ x.jsx("svg", {
		"aria-hidden": "true",
		className: t,
		style: n,
		width: "18",
		height: "18",
		viewBox: "0 0 24 24",
		fill: "none",
		stroke: "currentColor",
		strokeWidth: "1.7",
		strokeLinecap: "round",
		strokeLinejoin: "round",
		children: /* @__PURE__ */ x.jsx("path", { d: te[e] })
	});
}
function ne() {
	return /* @__PURE__ */ x.jsx("svg", {
		"aria-hidden": "true",
		width: "30",
		height: "32",
		viewBox: "0 0 30 32",
		fill: "none",
		children: /* @__PURE__ */ x.jsx("path", {
			d: "m17 1-3 11H3l9 7-4 12 19-17H16l5-13h-4Z",
			fill: "currentColor"
		})
	});
}
// src/Dialog.tsx
function N({ title: e, onClose: t, children: n, className: i = "" }) {
	let a = r.useRef(null), o = r.useId();
	return r.useEffect(() => {
		let e = a.current, t = document.activeElement;
		return e?.showModal(), () => {
			e?.close(), t instanceof HTMLElement && t.isConnected && t.focus();
		};
	}, []), /* @__PURE__ */ x.jsxs("dialog", {
		ref: a,
		className: `console-dialog ${i}`,
		"aria-labelledby": o,
		onCancel: (e) => {
			e.preventDefault(), t();
		},
		onClose: () => {
			t(), window.setTimeout(() => {
				a.current && !a.current.open && a.current.showModal();
			});
		},
		children: [/* @__PURE__ */ x.jsxs("div", {
			className: "dialog-heading",
			children: [/* @__PURE__ */ x.jsx("h2", {
				id: o,
				children: e
			}), /* @__PURE__ */ x.jsx("button", {
				className: "icon-button",
				type: "button",
				"aria-label": "Close dialog",
				onClick: t,
				children: /* @__PURE__ */ x.jsx(M, { name: "close" })
			})]
		}), n]
	});
}
// src/LogExcerpt.tsx
var P = 1e3, re = 1e5;
function ie(e, t) {
	let n = URL.createObjectURL(new Blob([e], { type: "text/plain;charset=utf-8" })), r = document.createElement("a");
	r.href = n, r.download = t, r.click(), setTimeout(() => URL.revokeObjectURL(n), 0);
}
function ae({ text: e, onClose: t }) {
	let n = e.split("\n").slice(0, P).join("\n").slice(0, re), [i, a] = r.useState(n), [o, s] = r.useState(""), [c, l] = r.useState("");
	function u(e) {
		a(e.split("\n").slice(0, P).join("\n").slice(0, re)), l("");
	}
	async function d() {
		try {
			await navigator.clipboard.writeText(i), l("Prepared excerpt copied.");
		} catch {
			l("Copy unavailable. Download the prepared excerpt instead.");
		}
	}
	return /* @__PURE__ */ x.jsxs(N, {
		title: "Prepare log excerpt",
		onClose: t,
		children: [
			/* @__PURE__ */ x.jsx("p", { children: "This frozen preview starts with the visible lines, including your search. Edit it to remove lines before sharing. Processing stays in this browser." }),
			/* @__PURE__ */ x.jsxs("p", {
				className: "muted",
				children: [
					"Limited to the first 1,000 lines and 100,000 characters.",
					n !== e && " The visible selection was truncated.",
					" Masking is assistance only; review the entire preview for sensitive information."
				]
			}),
			/* @__PURE__ */ x.jsxs("label", {
				className: "excerpt-label",
				children: ["Excerpt preview", /* @__PURE__ */ x.jsx("textarea", {
					"aria-label": "Excerpt preview",
					rows: 12,
					maxLength: re,
					value: i,
					onChange: (e) => u(e.target.value)
				})]
			}),
			/* @__PURE__ */ x.jsxs("label", {
				className: "excerpt-label",
				children: ["Exact value to mask", /* @__PURE__ */ x.jsx("input", {
					value: o,
					onChange: (e) => s(e.target.value),
					autoComplete: "off"
				})]
			}),
			/* @__PURE__ */ x.jsxs("div", {
				className: "dialog-actions",
				children: [/* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					disabled: !o,
					onClick: () => {
						u(i.split(o).join("[MASKED]")), s("");
					},
					children: "Mask exact value"
				}), /* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					onClick: () => u(i.replace(/(\b(?:password|token|secret|api[_-]?key)\s*[=:]\s*)([^\s,;]+)/gi, "$1[MASKED]").replace(/(\bBearer\s+)[A-Za-z0-9._~+\/-]+/gi, "$1[MASKED]")),
					children: "Mask common credentials"
				})]
			}),
			c && /* @__PURE__ */ x.jsx("p", {
				role: "status",
				children: c
			}),
			/* @__PURE__ */ x.jsxs("div", {
				className: "dialog-actions",
				children: [/* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					disabled: !i,
					onClick: () => void d(),
					children: "Copy prepared excerpt"
				}), /* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					disabled: !i,
					onClick: () => ie(i, "spark-log-excerpt.txt"),
					children: "Download prepared excerpt"
				})]
			})
		]
	});
}
// src/diagnosticReport.ts
var oe = /* @__PURE__ */ new Set([
	"cause_unknown",
	"collection_incomplete",
	"container_failed",
	"crash_loop",
	"deadline_exceeded",
	"image_pull_failed",
	"insufficient_resources",
	"oom_killed",
	"permission_denied",
	"pvc_missing",
	"taint_mismatch",
	"unschedulable"
]), se = /* @__PURE__ */ new Set([
	"info",
	"warning",
	"error"
]);
function ce(e) {
	return Number.isSafeInteger(e) && e >= 0 ? e : null;
}
function le(e) {
	let t = /* @__PURE__ */ new Map();
	for (let n of e.findings) {
		let e = oe.has(n.code) ? n.code : "unknown", r = se.has(n.severity) ? n.severity : "unknown", i = `${e}/${r}`, a = t.get(i);
		a ? a.count++ : t.set(i, {
			code: e,
			severity: r,
			count: 1
		});
	}
	return t;
}
var ue = /* @__PURE__ */ new Set([
	"Pending",
	"Running",
	"Failed",
	"Succeeded",
	"Unknown"
]), de = /* @__PURE__ */ new Set([
	"events_denied",
	"events_unavailable",
	"events_limit",
	"executors_denied",
	"executors_unavailable",
	"executors_limit",
	"executor_ownership",
	"unknown"
]), fe = /* @__PURE__ */ new Set([
	"verify_image_access",
	"check_scheduler",
	"check_permissions",
	"check_volume",
	"check_memory",
	"check_runtime",
	"inspect_termination",
	"check_coverage",
	"collect_evidence"
]), F = /* @__PURE__ */ new Set([
	"driver",
	"executor",
	"unknown"
]), I = /* @__PURE__ */ new Set([
	"main",
	"init",
	"other",
	"unknown"
]), pe = /* @__PURE__ */ new Set([
	"current",
	"previous",
	"unknown"
]), me = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?\+00:00$/;
function he(e) {
	return typeof e == "object" && !!e && !Array.isArray(e);
}
function ge(e, t) {
	return Array.isArray(e) && e.length <= t.size && e.every((e) => t.has(e));
}
function _e(e) {
	let t = e.incident;
	if (!he(t) || !he(t.coverage)) return null;
	let { captured_at: n, driver_phase: r, coverage: i, findings: a, next_checks: o } = t, { pods: s, events: c, incomplete: l } = i;
	if (t.schema_version !== 1 || t.operation !== "run_inspect" || t.error !== null || t.output_verification !== "unknown" || typeof n != "string" || !me.test(n) || !Number.isFinite(Date.parse(n)) || n !== e.collected_at || typeof r != "string" || !ue.has(r) || s !== ce(e.inspected_pods) || c !== ce(e.inspected_events) || typeof l != "boolean" || l !== e.incomplete || !ge(i.gaps, de) || !!i.gaps.length !== l || !ge(o, fe) || !Array.isArray(a)) return null;
	let u = [], d = le(e);
	for (let e of a) {
		if (!e || !(oe.has(e.code) || e.code === "unknown") || !(se.has(e.severity) || e.severity === "unknown") || !F.has(e.pod_role) || !I.has(e.container_class) || !pe.has(e.attempt) || !ce(e.count)) return null;
		let { code: t, severity: n, pod_role: r, container_class: i, attempt: a, count: o } = e, s = `${t}/${n}`, c = d.get(s);
		if (!c || o > c.count) return null;
		c.count -= o, c.count === 0 && d.delete(s), u.push({
			code: t,
			severity: n,
			pod_role: r,
			container_class: i,
			attempt: a,
			count: o
		});
	}
	return d.size ? null : {
		schema_version: 1,
		operation: "run_inspect",
		error: null,
		captured_at: n,
		driver_phase: r,
		output_verification: "unknown",
		coverage: {
			pods: s,
			events: c,
			incomplete: l,
			gaps: i.gaps
		},
		findings: u,
		next_checks: o
	};
}
// src/Diagnostics.tsx
var L = 25, ve = {
	severity: "",
	start: 0
}, ye = {
	error: "Errors",
	warning: "Warnings",
	info: "Info"
};
function be({ app: e, transport: t }) {
	var n;
	let [i, a] = r.useState(null), [{ severity: o, start: s }, c] = r.useState(ve), l = r.useRef(null), [u, f] = r.useState(null), [p, m] = r.useState(!1), [h, g] = r.useState(null), [_, v] = r.useState(0), [y, b] = r.useState(null), [S, C] = r.useState(!1), w = r.useRef(""), T = e.source === "kubernetes" && !!e.driver_pod && !!e.namespace && !!t.diagnoseApp;
	r.useLayoutEffect(() => {
		f(null);
		let n = `${e.namespace}/${e.app_id}/${e.driver_pod}/${e.driver_uid}/${e.created_at}/${e.driver_logs}/${e.source}`;
		if (w.current !== n && (a(null), b(null), w.current = n), g(null), C(T), !T) return;
		let r = new AbortController(), i = window.setTimeout(() => {
			r.abort(), C(!1), g("Diagnostics timed out after 20 seconds. Retry to check the latest pod states and events.");
		}, 2e4);
		return t.diagnoseApp(e, r.signal).then((e) => {
			window.clearTimeout(i), r.signal.aborted || (a(e), c(ve), b(/* @__PURE__ */ new Date()), C(!1));
		}, (e) => {
			window.clearTimeout(i), r.signal.aborted || (g(d(e)), C(!1));
		}), () => {
			window.clearTimeout(i), r.abort();
		};
	}, [
		e.app_id,
		e.created_at,
		e.driver_logs,
		e.driver_pod,
		e.driver_uid,
		e.namespace,
		e.source,
		T,
		t,
		_
	]);
	let E = r.useMemo(() => {
		let e = /* @__PURE__ */ new Map();
		if (i && i.findings.length > L) for (let t of i.findings) {
			if (!Object.hasOwn(ye, t.severity)) continue;
			let n = e.get(t.severity);
			n ? n.push(t) : e.set(t.severity, [t]);
		}
		return e;
	}, [i]), D = r.useMemo(() => i && e.driver_uid && !h && !S ? _e(i) : null, [
		i,
		e.driver_uid,
		h,
		S
	]), O = u === "redacted" && i ? (n = i, JSON.stringify({
		incomplete: n.incomplete !== !1,
		inspected_pods: ce(n.inspected_pods),
		inspected_events: ce(n.inspected_events),
		findings: Array.from(le(n).values())
	}, null, 2)) : null, ee = u === "incident" && D ? JSON.stringify(p ? {
		...D,
		captured_at: null
	} : D, null, 2) : null;
	if (!T) return null;
	let k = i?.findings ?? [], A = E.get(o) ?? k, te = k.length > L, M = Math.min(s + L, A.length);
	function ne(e, t = o) {
		c({
			start: e,
			severity: t
		}), l.current?.scrollIntoView({ block: "start" });
	}
	return /* @__PURE__ */ x.jsxs("section", {
		className: "diagnostics",
		"aria-label": "Application diagnostics",
		children: [
			/* @__PURE__ */ x.jsx("h3", { children: "Diagnostics" }),
			/* @__PURE__ */ x.jsx("p", {
				className: "muted",
				children: /* @__PURE__ */ x.jsx(j, {
					fetchedAt: y,
					label: "Diagnostic snapshot"
				})
			}),
			i && /* @__PURE__ */ x.jsxs("div", {
				className: "app-links",
				children: [
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						"aria-disabled": S,
						onClick: () => {
							S || v((e) => e + 1);
						},
						children: "Refresh diagnostics"
					}),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						disabled: S,
						"aria-expanded": u === "redacted",
						onClick: () => f(u === "redacted" ? null : "redacted"),
						children: O ? "Hide preview" : "Preview redacted report"
					}),
					D && /* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						"aria-expanded": u === "incident",
						onClick: () => f(u === "incident" ? null : "incident"),
						children: ee ? "Hide incident preview" : "Preview incident report"
					})
				]
			}),
			!i && !h && /* @__PURE__ */ x.jsx("p", {
				role: "status",
				children: "Checking pod states and events…"
			}),
			h && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-error",
				role: "alert",
				children: [
					/* @__PURE__ */ x.jsx("p", { children: h }),
					i && /* @__PURE__ */ x.jsx("p", { children: "Previous diagnostic snapshot is still shown." }),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						onClick: () => v((e) => e + 1),
						children: "Retry diagnostics"
					})
				]
			}),
			i && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
				/* @__PURE__ */ x.jsxs("p", {
					className: "muted",
					children: [
						i.inspected_pods,
						" pods · ",
						i.inspected_events,
						" events inspected"
					]
				}),
				i.incomplete && /* @__PURE__ */ x.jsx("p", {
					className: "notice",
					role: "status",
					children: "Some evidence was unavailable or exceeded collection limits."
				}),
				ee && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
					/* @__PURE__ */ x.jsxs("label", {
						className: "excerpt-label",
						children: ["Incident report JSON", /* @__PURE__ */ x.jsx("textarea", {
							rows: 12,
							value: ee,
							readOnly: !0
						})]
					}),
					/* @__PURE__ */ x.jsx("p", {
						className: "muted",
						children: "Review before sharing. This snapshot includes driver phase, evidence gaps, grouped findings and suggested checks. Data output remains unverified. Names, identifiers and free text stay out of the file."
					}),
					/* @__PURE__ */ x.jsxs("div", {
						className: "app-links",
						children: [/* @__PURE__ */ x.jsxs("label", { children: [/* @__PURE__ */ x.jsx("input", {
							type: "checkbox",
							checked: p,
							onChange: (e) => m(e.target.checked)
						}), "Omit capture time"] }), /* @__PURE__ */ x.jsx("button", {
							className: "button button-secondary",
							onClick: () => ie(ee, "spark-incident.json"),
							children: "Download incident report"
						})]
					})
				] }),
				O && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
					/* @__PURE__ */ x.jsxs("label", {
						className: "excerpt-label",
						children: ["Redacted diagnostic JSON", /* @__PURE__ */ x.jsx("textarea", {
							rows: 10,
							value: O,
							readOnly: !0
						})]
					}),
					/* @__PURE__ */ x.jsxs("p", {
						className: "muted",
						children: ["Review before sharing. This file includes only counts, collection completeness, finding codes and severities. Names, identifiers and event text stay out of the file.", te && " Counts include all findings across pages and filters."]
					}),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						onClick: () => ie(O, "spark-diagnostics-redacted.json"),
						children: "Download redacted report"
					})
				] }),
				i.findings.length === 0 && /* @__PURE__ */ x.jsx("p", { children: "No specific problems observed in this snapshot." }),
				/* @__PURE__ */ x.jsxs("div", {
					ref: l,
					children: [te && /* @__PURE__ */ x.jsxs("div", {
						className: "diagnostic-controls",
						children: [
							/* @__PURE__ */ x.jsxs("select", {
								"aria-label": "Filter findings by severity",
								value: o,
								onChange: (e) => ne(0, e.target.value),
								children: [/* @__PURE__ */ x.jsxs("option", {
									value: "",
									children: [
										"All severities (",
										k.length,
										")"
									]
								}), Object.entries(ye).map(([e, t]) => {
									let n = E.get(e)?.length;
									return n ? /* @__PURE__ */ x.jsxs("option", {
										value: e,
										children: [
											t,
											" (",
											n,
											")"
										]
									}, e) : null;
								})]
							}),
							/* @__PURE__ */ x.jsx("span", {
								className: "muted",
								role: "status",
								children: A.length === 1 ? "1 finding" : `${s + 1}–${M} of ${A.length} findings`
							}),
							A.length > L && /* @__PURE__ */ x.jsxs("div", {
								className: "app-links",
								children: [/* @__PURE__ */ x.jsx("button", {
									className: "button button-secondary button-small",
									disabled: s === 0,
									onClick: () => ne(s - L),
									children: "Previous findings"
								}), /* @__PURE__ */ x.jsx("button", {
									className: "button button-secondary button-small",
									disabled: M === A.length,
									onClick: () => ne(M),
									children: "Next findings"
								})]
							})
						]
					}), A.slice(s, M).map((e, t) => /* @__PURE__ */ x.jsxs("article", {
						className: "diagnostic-finding",
						children: [
							/* @__PURE__ */ x.jsx("h4", { children: e.summary }),
							/* @__PURE__ */ x.jsxs("p", {
								className: "muted",
								children: [
									e.severity,
									" · ",
									e.resource,
									e.container && ` / ${e.container}`
								]
							}),
							/* @__PURE__ */ x.jsx("p", { children: e.evidence }),
							/* @__PURE__ */ x.jsxs("p", { children: [
								/* @__PURE__ */ x.jsx("strong", { children: "Next step:" }),
								" ",
								e.remediation
							] })
						]
					}, `${e.code}-${e.resource}-${e.container ?? ""}-${t}`))]
				})
			] })
		]
	});
}
// src/Applications.tsx
var xe = 50, Se = [
	"Running",
	"Pending",
	"Succeeded",
	"Failed",
	"Unknown"
], Ce = ["Succeeded", "Failed"], we = new Intl.Collator(void 0, {
	numeric: !0,
	sensitivity: "base"
}), Te = {
	name: "Name",
	app_id: "App ID",
	driver_pod: "Driver pod",
	driver_uid: "Driver UID",
	image: "Image",
	node_name: "Node",
	spark_version: "Spark version"
}, Ee = Object.keys(Te);
function et(e) {
	return e === "longest" || e === "shortest";
}
function tt(e, t) {
	if (t === "default") return e;
	if (t === "name-asc" || t === "name-desc") {
		let n = t === "name-asc" ? 1 : -1;
		return [...e].sort((e, t) => !e.name || !t.name ? Number(!e.name) - Number(!t.name) : n * we.compare(e.name, t.name));
	}
	let n = Date.now(), r = et(t), i = t === "newest" || t === "longest" ? -1 : 1;
	return e.map((e) => ({
		app: e,
		time: r ? function(e, t) {
			let n = Date.parse(e.started_at ?? ""), r = e.finished_at ? Date.parse(e.finished_at) : e.status === "Running" ? t : NaN;
			return r >= n ? r - n : NaN;
		}(e, n) : Date.parse(e.created_at ?? "")
	})).sort((e, t) => Number.isNaN(e.time) || Number.isNaN(t.time) ? Number(Number.isNaN(e.time)) - Number(Number.isNaN(t.time)) : i * (e.time - t.time)).map(({ app: e }) => e);
}
function nt({ status: e }) {
	let t = Se.includes(e) ? e.toLowerCase() : "unknown";
	return /* @__PURE__ */ x.jsxs("span", {
		className: `status-badge status-${t}`,
		children: [/* @__PURE__ */ x.jsx("span", { className: "status-dot" }), e || "Unknown"]
	});
}
function rt(e) {
	if (!e) return "—";
	let t = new Date(e);
	return Number.isNaN(t.getTime()) ? "—" : t.toLocaleString(void 0, {
		month: "short",
		day: "numeric",
		hour: "2-digit",
		minute: "2-digit"
	});
}
function it({ app: e, config: t, transport: n, onOpenLogs: r }) {
	if (e.sharedId) return null;
	let i = n.sparkUiUrl ? n.sparkUiUrl(e) : function(e, t) {
		return a(e.basePath, `/webserver/ui/${encodeURIComponent(t.namespace ?? "")}/${encodeURIComponent(t.app_id)}`);
	}(t, e), o = n.historyUrl ? n.historyUrl(e) : function(e, t) {
		return a(e.basePath, `/webserver/ui-history/history/${encodeURIComponent(t.app_id)}`);
	}(t, e), c = `${e.name || e.app_id} (${e.app_id})`;
	return /* @__PURE__ */ x.jsxs("div", {
		className: "app-links",
		children: [
			e.driver_logs && e.namespace && (t.embedded ? /* @__PURE__ */ x.jsxs("button", {
				className: "text-link",
				"aria-label": `Logs for ${c}`,
				"data-app-logs": e.app_id,
				onClick: () => r(e),
				children: [/* @__PURE__ */ x.jsx(M, { name: "logs" }), "Logs"]
			}) : /* @__PURE__ */ x.jsxs("a", {
				className: "text-link",
				"aria-label": `Logs for ${c}`,
				href: s(t, e),
				children: [/* @__PURE__ */ x.jsx(M, { name: "logs" }), "Logs"]
			})),
			e.spark_ui_proxy && e.namespace && e.status === "Running" && i && /* @__PURE__ */ x.jsxs("a", {
				className: "text-link",
				"aria-label": `Spark UI for ${c}`,
				href: i,
				target: "_blank",
				rel: "noopener noreferrer",
				children: ["Spark UI", /* @__PURE__ */ x.jsx(M, { name: "external" })]
			}),
			e.spark_history_proxy && o && /* @__PURE__ */ x.jsxs("a", {
				className: "text-link",
				"aria-label": `History for ${c}`,
				href: o,
				target: "_blank",
				rel: "noopener noreferrer",
				children: ["History", /* @__PURE__ */ x.jsx(M, { name: "external" })]
			}),
			!e.driver_logs && !e.spark_ui_proxy && !e.spark_history_proxy && /* @__PURE__ */ x.jsx("span", {
				className: "muted",
				children: "No links available"
			})
		]
	});
}
function at({ Resources: e, restoreLogsFor: t, onFocusRestored: n, config: i, transport: a, namespaceEditable: o, onOpenLogs: s, onNamespaceChange: l }) {
	let u = r.useRef(null), p = i.namespace, [m, h] = r.useState(i.namespace), [v, b] = r.useState([]), [S, C] = r.useState([]), [w, T] = r.useState(null), [E, D] = r.useState(!0), [O, ee] = r.useState(!1), [k, te] = r.useState(null), [ne, P] = r.useState(!1), [re, ie] = r.useState(!1), [ae, oe] = r.useState(i.historyEnabled), [se, ce] = r.useState(null), le = se?.cursor ? null : se?.message, [ue, de] = r.useState(null), [fe, F] = r.useState(""), [I, pe] = r.useState("all"), [me, he] = r.useState("all"), [ge, _e] = r.useState("default"), [L, ve] = r.useState(Math.max(0, i.refreshInterval)), [ye, we] = r.useState(null), [at, st] = r.useState(null), [ct, lt] = r.useState(null), [R, ut] = r.useState(null), [dt, ft] = r.useState(!1), [pt, mt] = r.useState(null), [ht, gt] = r.useState(null), _t = r.useRef(null), vt = r.useRef(null), yt = r.useRef(0), bt = r.useRef(!1), xt = r.useRef(!1), St = r.useCallback(async (e) => {
		let t = !!e;
		_t.current?.abort(), te(null);
		let n = new AbortController();
		_t.current = n, bt.current = !0, t || P(!1), t ? ie(!0) : ee(!0), ce(null);
		try {
			let r = [], i = e, o = t ? xe : Math.max(xe, yt.current), s = /* @__PURE__ */ new Set(), c = null, l = null;
			do {
				let e = await a.listApps({
					namespace: p,
					limit: xe,
					cursor: i,
					signal: n.signal
				});
				if (i ? l !== e.resource_version && (l = null) : l = e.resource_version ?? null, r.push(...e.items), c = e.next_cursor, t || !c || r.length >= o) break;
				if (s.has(c)) throw Error("The server returned a repeated page. Please refresh and try again.");
				s.add(c), i = c;
			} while (!n.signal.aborted);
			if (n.signal.aborted) return;
			t || P(!0), !t && !c && l && te({
				items: r,
				version: l,
				signal: n.signal
			}), b((e) => {
				let n = t ? [...e, ...r] : r;
				return yt.current = n.length, n;
			}), T(c), we(/* @__PURE__ */ new Date());
		} catch (t) {
			if (!n.signal.aborted) {
				let n = t instanceof f && [400, 410].includes(t.status);
				n && T(null), ce({
					message: d(t),
					cursor: n ? void 0 : e
				});
			}
		} finally {
			_t.current === n && !n.signal.aborted && (bt.current = !1, D(!1), ee(!1), ie(!1));
		}
	}, [p, a]), Ct = r.useCallback(async () => {
		if (vt.current?.abort(), !i.historyEnabled) {
			C([]), oe(!1);
			return;
		}
		let e = new AbortController();
		vt.current = e, xt.current = !0, oe(!0), de(null);
		try {
			let t = await a.listHistory({ signal: e.signal });
			e.signal.aborted || (C(t), st(/* @__PURE__ */ new Date()));
		} catch (t) {
			e.signal.aborted || de(d(t));
		} finally {
			vt.current === e && (xt.current = !1), e.signal.aborted || oe(!1);
		}
	}, [i.historyEnabled, a]);
	r.useEffect(() => {
		h(i.namespace);
	}, [i.namespace]), r.useEffect(() => (yt.current = 0, b([]), T(null), lt(null), we(null), D(!0), St(), () => _t.current?.abort()), [St]), r.useEffect(() => (Ct(), () => vt.current?.abort()), [Ct]);
	let wt = !!i.stopRefreshWhenFinished && v.length > 0 && v.every((e) => Ce.includes(e.status)), Tt = y({
		config: i,
		snapshot: k,
		enabled: L > 0 && !wt,
		paused: !!(ct || R),
		reload: St,
		invalidate() {
			te(null), P(!1), (ct || R) && ce({ message: "The live snapshot is out of date." });
		},
		publish(e) {
			yt.current = e.length, b(e), we(/* @__PURE__ */ new Date());
		}
	});
	r.useEffect(() => {
		if (!L || ct || R || wt) return;
		let e = window.setInterval(() => {
			!document.hidden && !bt.current && (Tt.current || St(), xt.current || Ct());
		}, L * 1e3);
		return () => window.clearInterval(e);
	}, [
		L,
		St,
		Ct,
		ct,
		R,
		wt,
		Tt
	]), r.useEffect(() => {
		if (!t || E) return;
		let e = Array.from(u.current?.querySelectorAll("[data-app-logs]") ?? []).find((e) => e.dataset.appLogs === t);
		e ? e.focus() : (u.current?.querySelector("h1")?.focus(), gt("The previous application's Logs control is unavailable. Applications are shown.")), n?.();
	}, [
		t,
		E,
		n
	]);
	let Et = r.useMemo(() => g(v, S), [v, S]), en = r.useMemo(() => tt(Et, ge), [Et, ge]), tn = r.useMemo(() => {
		let e = fe.trim().toLowerCase(), t = I === "all" ? Ee : [I];
		return en.filter((n) => (me === "all" || n.status === me) && (!e || t.some((t) => n[t]?.toLowerCase().includes(e))));
	}, [
		en,
		fe,
		I,
		me
	]), z = Et.find((e) => e.rowKey === ct);
	r.useEffect(() => {
		z || !ct || E || O || ae || (lt(null), u.current?.querySelector("h1")?.focus(), gt("The selected application is no longer listed. Its details were closed."));
	}, [
		ct,
		z,
		E,
		O,
		ae
	]);
	let nn = r.useMemo(() => {
		let e = /* @__PURE__ */ new Map();
		for (let { status: t } of Et) e.set(t, (e.get(t) ?? 0) + 1);
		return e;
	}, [Et]), rn = [.../* @__PURE__ */ new Set([
		0,
		5,
		10,
		30,
		60,
		L
	])].sort((e, t) => e - t), an = R && z && _(z) && z.app_id === R.app.app_id && z.namespace === R.app.namespace && z.namespace === p && z.driver_uid === R.app.driver_uid && z.driver_pod === R.app.driver_pod && z.created_at === R.app.created_at && (R.action === "kill" ? i.allowKill && z.status === "Running" : i.allowDelete), on = an && ne && !O && !re;
	async function sn() {
		if (R?.app.namespace && on && !dt) {
			ft(!0), mt(null);
			try {
				let { app: e, action: t } = R;
				t === "kill" ? await a.killApp(e.namespace, e.app_id, e.driver_uid) : await a.deleteApp(e.namespace, e.app_id, e.driver_uid), gt(t === "kill" ? `Stop requested for ${e.name || e.app_id}.` : `Deletion requested for ${e.name || e.app_id}.`), ut(null), t === "delete" && lt(null), St();
			} catch (e) {
				e instanceof f && [404, 409].includes(e.status) ? (P(!1), ce({ message: d(e) })) : mt(d(e));
			} finally {
				ft(!1);
			}
		}
	}
	function cn(e, t) {
		mt(null), ut({
			app: e,
			action: t,
			fetchedAt: e.source === "history" ? at : ye
		});
	}
	return /* @__PURE__ */ x.jsxs("div", {
		ref: u,
		children: [
			/* @__PURE__ */ x.jsxs("header", {
				className: "page-heading",
				children: [/* @__PURE__ */ x.jsxs("div", { children: [
					/* @__PURE__ */ x.jsx("div", {
						className: "eyebrow",
						children: i.contextLabel || "SPARK ON KUBERNETES"
					}),
					/* @__PURE__ */ x.jsxs("h1", {
						tabIndex: -1,
						children: ["Applications", /* @__PURE__ */ x.jsx("span", {
							className: "heading-dot",
							children: "."
						})]
					}),
					/* @__PURE__ */ x.jsx("p", {
						className: "page-description",
						children: "Inspect application status, open Spark UIs, and manage driver logs."
					})
				] }), /* @__PURE__ */ x.jsxs("button", {
					type: "button",
					className: "button button-secondary refresh-button",
					disabled: O || re,
					onClick: () => {
						St(), Ct();
					},
					children: [/* @__PURE__ */ x.jsx(M, {
						name: "refresh",
						className: O ? "spinning" : ""
					}), O && !E ? "Refreshing…" : "Refresh"]
				})]
			}),
			/* @__PURE__ */ x.jsxs("div", {
				className: "scope-bar",
				children: [o && i.namespaces?.length ? /* @__PURE__ */ x.jsxs("div", {
					className: "namespace-form",
					children: [/* @__PURE__ */ x.jsxs("label", {
						htmlFor: "console-namespace",
						children: [/* @__PURE__ */ x.jsx(M, { name: "layers" }), "Namespace"]
					}), /* @__PURE__ */ x.jsx("select", {
						id: "console-namespace",
						value: p,
						onChange: (e) => l(e.target.value),
						children: i.namespaces.map((e) => /* @__PURE__ */ x.jsx("option", {
							value: e,
							children: e
						}, e))
					})]
				}) : o ? /* @__PURE__ */ x.jsxs("form", {
					className: "namespace-form",
					onSubmit: (e) => {
						e.preventDefault(), m.trim() && l(m.trim());
					},
					children: [
						/* @__PURE__ */ x.jsxs("label", {
							htmlFor: "console-namespace",
							children: [/* @__PURE__ */ x.jsx(M, { name: "layers" }), "Namespace"]
						}),
						/* @__PURE__ */ x.jsx("input", {
							id: "console-namespace",
							value: m,
							onChange: (e) => h(e.target.value),
							required: !0,
							maxLength: 63,
							pattern: "[a-z0-9](([a-z0-9]|-)*[a-z0-9])?",
							title: "Use lowercase letters, numbers, and hyphens; start and end with a letter or number.",
							autoComplete: "off",
							spellCheck: !1
						}),
						/* @__PURE__ */ x.jsxs("button", {
							className: "button button-small button-secondary",
							type: "submit",
							disabled: !m.trim() || m.trim() === p,
							children: ["Apply", /* @__PURE__ */ x.jsx(M, { name: "arrow" })]
						})
					]
				}) : /* @__PURE__ */ x.jsxs("span", {
					className: "namespace-label",
					children: [
						/* @__PURE__ */ x.jsx(M, { name: "layers" }),
						"Namespace ",
						/* @__PURE__ */ x.jsx("strong", { children: p })
					]
				}), /* @__PURE__ */ x.jsx("div", {
					className: "refresh-settings",
					children: wt ? /* @__PURE__ */ x.jsx("span", { children: "Auto-refresh ended" }) : /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsx("label", {
						htmlFor: "console-refresh",
						children: "Auto-refresh"
					}), /* @__PURE__ */ x.jsx("select", {
						id: "console-refresh",
						value: L,
						onChange: (e) => ve(Number(e.target.value)),
						children: rn.map((e) => /* @__PURE__ */ x.jsx("option", {
							value: e,
							children: e ? `Every ${e}s` : "Off"
						}, e))
					})] })
				})]
			}),
			/* @__PURE__ */ x.jsx("section", {
				className: "stats-grid",
				"aria-label": "Loaded application counts",
				children: [
					["all", `Across loaded pages${i.historyEnabled ? " and history" : ""}`],
					["Running", "Currently processing"],
					["Pending", "Waiting to start"],
					["Failed", "May need your attention"]
				].map(([e, t]) => /* @__PURE__ */ x.jsxs("button", {
					className: "stat-card",
					"aria-pressed": me === e,
					title: e === "all" || me === e ? "Show all statuses" : `Filter by status: ${e}`,
					onClick: () => he(me === e ? "all" : e),
					children: [
						/* @__PURE__ */ x.jsxs("span", {
							className: "stat-label",
							children: [e === "all" ? "Loaded applications" : e, e === "all" ? /* @__PURE__ */ x.jsx(M, { name: "layers" }) : /* @__PURE__ */ x.jsx("span", { className: `stat-marker marker-${e.toLowerCase()}` })]
						}),
						/* @__PURE__ */ x.jsx("strong", { children: E ? "—" : e === "all" ? Et.length : nn.get(e) ?? 0 }),
						/* @__PURE__ */ x.jsx("span", {
							className: "stat-note",
							children: t
						})
					]
				}, e))
			}),
			wt && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-info",
				role: "status",
				children: [/* @__PURE__ */ x.jsx(M, { name: "clock" }), /* @__PURE__ */ x.jsxs("span", { children: [/* @__PURE__ */ x.jsx("strong", { children: "Live refresh ended." }), " The application has finished, so this view no longer updates automatically. Use Refresh to check its latest state."] })]
			}),
			ht && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-success",
				role: "status",
				children: [
					/* @__PURE__ */ x.jsx(M, { name: "check" }),
					/* @__PURE__ */ x.jsx("span", { children: ht }),
					/* @__PURE__ */ x.jsx("button", {
						className: "icon-button",
						"aria-label": "Dismiss notification",
						onClick: () => gt(null),
						children: /* @__PURE__ */ x.jsx(M, { name: "close" })
					})
				]
			}),
			se && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-error",
				role: "alert",
				children: [
					/* @__PURE__ */ x.jsx(M, { name: "alert" }),
					/* @__PURE__ */ x.jsxs("span", { children: [
						/* @__PURE__ */ x.jsx("strong", { children: se.cursor ? "The next page could not be loaded." : "Applications could not be refreshed." }),
						" ",
						se.message
					] }),
					/* @__PURE__ */ x.jsx("button", {
						className: "text-link",
						onClick: () => void St(se.cursor),
						children: "Try again"
					})
				]
			}),
			i.embedded && i.partialSubmission && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-warning",
				role: "status",
				children: [/* @__PURE__ */ x.jsx(M, { name: "alert" }), /* @__PURE__ */ x.jsxs("span", { children: [/* @__PURE__ */ x.jsx("strong", { children: "Submission failed after driver creation." }), " The driver may still be running. Check the task log, driver status and application output before retrying."] })]
			}),
			ue && /* @__PURE__ */ x.jsxs("div", {
				className: "notice notice-warning",
				role: "status",
				children: [
					/* @__PURE__ */ x.jsx(M, { name: "alert" }),
					/* @__PURE__ */ x.jsxs("span", { children: [
						/* @__PURE__ */ x.jsx("strong", { children: "History is unavailable." }),
						" Live applications are still shown. ",
						ue
					] }),
					/* @__PURE__ */ x.jsx("button", {
						className: "text-link",
						onClick: () => void Ct(),
						children: "Retry history"
					})
				]
			}),
			/* @__PURE__ */ x.jsxs("section", {
				className: "applications-card",
				"aria-label": "Applications",
				children: [
					/* @__PURE__ */ x.jsxs("div", {
						className: "table-toolbar application-controls",
						children: [/* @__PURE__ */ x.jsxs("div", {
							className: "section-title",
							children: [/* @__PURE__ */ x.jsx("h2", { children: "Workloads" }), /* @__PURE__ */ x.jsxs("span", {
								className: "count-pill",
								children: [Et.length, " loaded"]
							})]
						}), /* @__PURE__ */ x.jsxs("div", {
							className: "table-filters",
							children: [
								/* @__PURE__ */ x.jsxs("div", {
									className: "workload-search",
									children: [/* @__PURE__ */ x.jsxs("select", {
										"aria-label": "Search field",
										value: I,
										onChange: (e) => pe(e.target.value),
										children: [/* @__PURE__ */ x.jsx("option", {
											value: "all",
											children: "All fields"
										}), Ee.map((e) => /* @__PURE__ */ x.jsx("option", {
											value: e,
											children: Te[e]
										}, e))]
									}), /* @__PURE__ */ x.jsxs("label", {
										className: "search-field",
										children: [
											/* @__PURE__ */ x.jsx(M, { name: "search" }),
											/* @__PURE__ */ x.jsx("span", {
												className: "sr-only",
												children: "Search loaded applications"
											}),
											/* @__PURE__ */ x.jsx("input", {
												type: "search",
												placeholder: I === "all" ? "Search applications…" : `Search ${Te[I]}…`,
												value: fe,
												onChange: (e) => F(e.target.value)
											})
										]
									})]
								}),
								/* @__PURE__ */ x.jsxs("label", {
									className: "status-select",
									children: [/* @__PURE__ */ x.jsx("span", {
										className: "sr-only",
										children: "Filter by status"
									}), /* @__PURE__ */ x.jsxs("select", {
										value: me,
										onChange: (e) => he(e.target.value),
										children: [/* @__PURE__ */ x.jsx("option", {
											value: "all",
											children: "All statuses"
										}), Se.map((e) => /* @__PURE__ */ x.jsx("option", {
											value: e,
											children: e
										}, e))]
									})]
								}),
								/* @__PURE__ */ x.jsxs("label", {
									className: "status-select",
									children: [/* @__PURE__ */ x.jsx("span", {
										className: "sr-only",
										children: "Sort loaded applications"
									}), /* @__PURE__ */ x.jsxs("select", {
										value: ge,
										onChange: (e) => _e(e.target.value),
										children: [
											/* @__PURE__ */ x.jsx("option", {
												value: "default",
												children: "Default order"
											}),
											/* @__PURE__ */ x.jsx("option", {
												value: "name-asc",
												children: "Name A–Z"
											}),
											/* @__PURE__ */ x.jsx("option", {
												value: "name-desc",
												children: "Name Z–A"
											}),
											/* @__PURE__ */ x.jsx("option", {
												value: "newest",
												children: "Newest first"
											}),
											/* @__PURE__ */ x.jsx("option", {
												value: "oldest",
												children: "Oldest first"
											}),
											/* @__PURE__ */ x.jsx("option", {
												value: "longest",
												children: "Longest runtime"
											}),
											/* @__PURE__ */ x.jsx("option", {
												value: "shortest",
												children: "Shortest runtime"
											})
										]
									})]
								})
							]
						})]
					}),
					E ? /* @__PURE__ */ x.jsxs("div", {
						className: "empty-state",
						role: "status",
						children: [
							/* @__PURE__ */ x.jsx("span", { className: "loading-ring" }),
							/* @__PURE__ */ x.jsx("h3", { children: "Loading applications" }),
							/* @__PURE__ */ x.jsxs("p", { children: [
								"Checking the workloads in ",
								p,
								"."
							] })
						]
					}) : tn.length === 0 ? /* @__PURE__ */ x.jsxs("div", {
						className: "empty-state",
						children: [
							/* @__PURE__ */ x.jsx("div", {
								className: "empty-icon",
								children: /* @__PURE__ */ x.jsx(M, { name: fe || me !== "all" ? "search" : "layers" })
							}),
							/* @__PURE__ */ x.jsx("h3", { children: fe || me !== "all" ? "No matching applications" : le ? "Applications are unavailable" : "A little quiet here" }),
							/* @__PURE__ */ x.jsx("p", { children: fe || me !== "all" ? "Try a different search or status. Filters apply to loaded applications." : le ? "Try refreshing the list when the connection is available." : `No applications have been found in ${p}${i.historyEnabled ? " or the loaded history" : ""}.` }),
							(fe || me !== "all") && /* @__PURE__ */ x.jsx("button", {
								className: "button button-secondary",
								onClick: () => {
									F(""), pe("all"), he("all");
								},
								children: "Clear filters"
							})
						]
					}) : /* @__PURE__ */ x.jsx("div", {
						className: "table-scroll",
						children: /* @__PURE__ */ x.jsxs("table", {
							className: "application-table workload-table",
							children: [
								/* @__PURE__ */ x.jsxs("caption", {
									className: "sr-only",
									children: [
										"Loaded Spark applications in ",
										p,
										"; archived applications may have no namespace."
									]
								}),
								/* @__PURE__ */ x.jsx("thead", { children: /* @__PURE__ */ x.jsxs("tr", { children: [
									/* @__PURE__ */ x.jsxs("th", {
										scope: "col",
										"aria-sort": ge === "name-asc" || ge === "shortest" ? "ascending" : ge === "name-desc" || ge === "longest" ? "descending" : void 0,
										children: ["Application", et(ge) && " · Runtime"]
									}),
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										children: "Status"
									}),
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										className: "column-created",
										"aria-sort": ge === "newest" ? "descending" : ge === "oldest" ? "ascending" : void 0,
										children: "Created"
									}),
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										className: "column-driver",
										children: "Driver"
									}),
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										children: "Quick links"
									}),
									/* @__PURE__ */ x.jsx("th", {
										scope: "col",
										children: /* @__PURE__ */ x.jsx("span", {
											className: "sr-only",
											children: "Details"
										})
									})
								] }) }),
								/* @__PURE__ */ x.jsx("tbody", { children: tn.map((e) => /* @__PURE__ */ x.jsxs("tr", { children: [
									/* @__PURE__ */ x.jsxs("td", { children: [/* @__PURE__ */ x.jsx("button", {
										className: "application-name",
										onClick: () => lt(e.rowKey),
										children: e.name || e.app_id
									}), /* @__PURE__ */ x.jsxs("div", {
										className: "application-meta",
										children: [
											/* @__PURE__ */ x.jsx("span", {
												className: "mono",
												title: e.app_id,
												children: e.app_id
											}),
											et(ge) && /* @__PURE__ */ x.jsxs("span", {
												className: "muted",
												children: [
													/* @__PURE__ */ x.jsx(A, { app: e }),
													" ",
													e.status === "Running" && !e.finished_at ? "elapsed" : "runtime"
												]
											}),
											e.sharedId && e.driver_pod && /* @__PURE__ */ x.jsx("span", {
												className: "mono",
												title: e.driver_pod,
												children: e.driver_pod
											}),
											e.source === "history" && /* @__PURE__ */ x.jsx("span", {
												className: "archive-label",
												children: i.embedded ? "Driver removed · task reference" : "Archived · namespace unknown"
											})
										]
									})] }),
									/* @__PURE__ */ x.jsx("td", { children: /* @__PURE__ */ x.jsx(nt, { status: e.status }) }),
									/* @__PURE__ */ x.jsxs("td", {
										className: "column-created",
										children: [/* @__PURE__ */ x.jsx("time", {
											dateTime: e.created_at || void 0,
											title: e.created_at || void 0,
											children: rt(e.created_at)
										}), !et(ge) && e.started_at && (e.finished_at || e.status === "Running") && /* @__PURE__ */ x.jsxs("span", {
											className: "muted cell-secondary",
											children: [
												/* @__PURE__ */ x.jsx(A, { app: e }),
												" ",
												e.finished_at ? "runtime" : "elapsed"
											]
										})]
									}),
									/* @__PURE__ */ x.jsxs("td", {
										className: "column-driver",
										children: [/* @__PURE__ */ x.jsx("span", {
											className: "driver-label mono",
											title: e.driver_pod || void 0,
											children: e.driver_pod || "—"
										}), /* @__PURE__ */ x.jsx("span", {
											className: "muted cell-secondary",
											children: e.spark_version ? `Spark ${e.spark_version}` : e.source === "history" ? i.embedded ? "Task reference" : "History server" : "Kubernetes"
										})]
									}),
									/* @__PURE__ */ x.jsxs("td", { children: [e.sharedId && /* @__PURE__ */ x.jsx("span", {
										className: "muted",
										children: "Shared application ID"
									}), /* @__PURE__ */ x.jsx(it, {
										app: e,
										config: i,
										transport: a,
										onOpenLogs: s
									})] }),
									/* @__PURE__ */ x.jsx("td", { children: /* @__PURE__ */ x.jsx("button", {
										className: "icon-button",
										"aria-label": `View details for ${e.name || e.app_id}`,
										onClick: () => lt(e.rowKey),
										children: /* @__PURE__ */ x.jsx(M, { name: "arrow" })
									}) })
								] }, e.rowKey)) })
							]
						})
					}),
					/* @__PURE__ */ x.jsxs("div", {
						className: "table-footer",
						children: [/* @__PURE__ */ x.jsxs("span", { children: [E ? "Loading…" : `Showing ${tn.length} of ${Et.length} loaded applications`, ae && !E ? " · Loading history…" : ""] }), w && /* @__PURE__ */ x.jsxs("button", {
							className: "button button-secondary button-small",
							disabled: re || O,
							onClick: () => void St(w),
							children: [re ? "Loading…" : "Load more", /* @__PURE__ */ x.jsx(M, { name: "arrow" })]
						})]
					})
				]
			}),
			/* @__PURE__ */ x.jsxs("div", {
				className: "page-footnote",
				children: [/* @__PURE__ */ x.jsxs("span", { children: [/* @__PURE__ */ x.jsx(M, { name: "clock" }), /* @__PURE__ */ x.jsx(j, {
					fetchedAt: ye,
					label: "Application list"
				})] }), /* @__PURE__ */ x.jsx("span", { children: "Counts reflect loaded applications, not the entire cluster." })]
			}),
			z && !R && /* @__PURE__ */ x.jsxs(N, {
				title: z.name || z.app_id,
				onClose: () => lt(null),
				children: [
					/* @__PURE__ */ x.jsxs("div", {
						className: "detail-summary",
						children: [/* @__PURE__ */ x.jsx(nt, { status: z.status }), /* @__PURE__ */ x.jsx("span", {
							className: "source-label",
							children: z.source === "history" ? i.embedded ? "Driver removed · task reference" : "Archived application" : "Kubernetes application"
						})]
					}),
					/* @__PURE__ */ x.jsxs("p", {
						className: "muted",
						children: [
							/* @__PURE__ */ x.jsx(j, {
								fetchedAt: z.source === "history" ? at : ye,
								label: "Application snapshot"
							}),
							" ",
							wt ? "Auto-refresh ended because the application finished." : L > 0 ? "Auto-refresh paused while details are open." : "Auto-refresh is off."
						]
					}),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						"aria-disabled": O || ae,
						onClick: () => {
							O || ae || (St(), Ct());
						},
						children: "Refresh application snapshot"
					}),
					(z.source === "history" ? ue : le) && /* @__PURE__ */ x.jsx("p", {
						role: "alert",
						children: "Snapshot refresh failed. Previous application data is still shown."
					}),
					z.sharedId && /* @__PURE__ */ x.jsx("p", {
						className: "notice notice-warning",
						role: "status",
						children: "Multiple drivers share this application ID. Logs, Spark UI, history, Stop and Delete need a unique ID."
					}),
					/* @__PURE__ */ x.jsx(ot, { selected: z }),
					/* @__PURE__ */ x.jsxs("div", {
						className: "detail-links",
						children: [!i.embedded && z.source === "kubernetes" && z.driver_logs && z.driver_uid && z.driver_pod && z.namespace && /* @__PURE__ */ x.jsxs("a", {
							className: "text-link",
							href: c(i, {
								namespace: z.namespace,
								app_id: z.app_id,
								driver_pod: z.driver_pod,
								driver_uid: z.driver_uid
							}),
							children: ["View this run ", /* @__PURE__ */ x.jsx(M, { name: "arrow" })]
						}), /* @__PURE__ */ x.jsx(it, {
							app: z,
							config: i,
							transport: a,
							onOpenLogs: s
						})]
					}),
					!i.embedded && e && z.source === "kubernetes" && z.driver_uid && /* @__PURE__ */ x.jsx(e, {
						app: z,
						config: i
					}, z.driver_uid),
					/* @__PURE__ */ x.jsx(be, {
						app: z,
						transport: a
					}),
					_(z) && (i.allowKill && z.status === "Running" || i.allowDelete) && /* @__PURE__ */ x.jsxs("div", {
						className: "dialog-actions destructive-actions",
						children: [i.allowKill && z.status === "Running" && /* @__PURE__ */ x.jsxs("button", {
							className: "button button-secondary",
							onClick: () => cn(z, "kill"),
							children: [/* @__PURE__ */ x.jsx(M, { name: "stop" }), "Stop application"]
						}), i.allowDelete && /* @__PURE__ */ x.jsxs("button", {
							className: "button button-danger-outline",
							onClick: () => cn(z, "delete"),
							children: [/* @__PURE__ */ x.jsx(M, { name: "trash" }), "Delete application"]
						})]
					})
				]
			}),
			R && /* @__PURE__ */ x.jsxs(N, {
				title: R.action === "kill" ? "Stop this application?" : "Delete this application?",
				onClose: () => {
					dt || ut(null);
				},
				className: "confirmation-dialog",
				children: [
					/* @__PURE__ */ x.jsx("div", {
						className: "confirmation-icon",
						children: /* @__PURE__ */ x.jsx(M, { name: R.action === "kill" ? "stop" : "trash" })
					}),
					/* @__PURE__ */ x.jsxs("p", { children: [
						/* @__PURE__ */ x.jsx("strong", { children: R.app.name || R.app.app_id }),
						" ",
						"in ",
						/* @__PURE__ */ x.jsx("strong", { children: R.app.namespace })
					] }),
					/* @__PURE__ */ x.jsxs("p", {
						className: "mono",
						children: [
							"Application ID: ",
							R.app.app_id,
							" · Driver pod:",
							" ",
							R.app.driver_pod || "Unknown"
						]
					}),
					/* @__PURE__ */ x.jsxs("p", {
						className: "muted",
						children: [
							/* @__PURE__ */ x.jsx(j, {
								fetchedAt: R.fetchedAt,
								label: "Application snapshot"
							}),
							" ",
							"Auto-refresh paused during confirmation."
						]
					}),
					/* @__PURE__ */ x.jsx("p", {
						className: "muted",
						children: R.action === "kill" ? "This stops the running driver. The application will stop processing, and its existing resources remain available for inspection." : "This removes the driver pod and its dependent resources. This action cannot be undone."
					}),
					!dt && !an && /* @__PURE__ */ x.jsx("p", {
						role: "alert",
						children: "The driver or available actions changed. Review the current application before trying again."
					}),
					!dt && an && !O && !ne && /* @__PURE__ */ x.jsxs("p", {
						role: "alert",
						children: [
							"Snapshot refresh failed. ",
							le,
							" Cancel and refresh the application snapshot before trying again."
						]
					}),
					pt && /* @__PURE__ */ x.jsx("div", {
						className: "notice notice-error",
						role: "alert",
						children: pt
					}),
					/* @__PURE__ */ x.jsxs("div", {
						className: "dialog-actions",
						children: [/* @__PURE__ */ x.jsx("button", {
							className: "button button-secondary",
							disabled: dt,
							onClick: () => ut(null),
							children: "Cancel"
						}), /* @__PURE__ */ x.jsx("button", {
							className: "button button-danger",
							disabled: dt || !on,
							onClick: () => void sn(),
							children: dt ? "Working…" : R.action === "kill" ? "Stop application" : "Delete application"
						})]
					})
				]
			})
		]
	});
}
function ot({ selected: e }) {
	return /* @__PURE__ */ x.jsxs("dl", {
		className: "detail-grid",
		children: [[
			["Application ID", e.app_id],
			["Namespace", e.namespace || "Unknown · archived application"],
			["Created", rt(e.created_at)],
			["Driver pod", e.driver_pod],
			["Image", e.image],
			["Spark version", e.spark_version],
			["Node", e.node_name],
			["Started", e.started_at && new Date(e.started_at).toLocaleString()],
			["Finished", e.finished_at && new Date(e.finished_at).toLocaleString()]
		].map(([e, t]) => /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: e }), /* @__PURE__ */ x.jsx("dd", { children: t || "—" })] }, e)), /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Duration" }), /* @__PURE__ */ x.jsx("dd", { children: /* @__PURE__ */ x.jsx(A, { app: e }) })] })]
	});
}
// src/Resources.tsx
var st = new Intl.NumberFormat(void 0, { maximumSignificantDigits: 4 });
function ct(e, t, n = 1) {
	let r = 0, i = 0;
	for (let { requests: a, attempt_hours: o } of e) {
		let e = a[t];
		e !== null && o !== null && (r += e * o / n, i++);
	}
	return {
		amount: i ? r : null,
		complete: i === e.length,
		label: i ? `${st.format(r)} (${i}/${e.length})` : "Unavailable"
	};
}
function lt(e) {
	let t = e.trim();
	return t ? t.length <= 24 && /^(?:\d+(?:\.\d*)?|\.\d+)$/.test(t) ? Number(t) : NaN : null;
}
function R({ cpu: e, memory: t, partial: n }) {
	let [i, a] = r.useState(""), [o, s] = r.useState(""), c = lt(i), l = lt(o), u = c != null && e.amount != null ? c * e.amount : null, d = l != null && t.amount != null ? l * t.amount : null, f = n || !e.complete || !t.complete || u == null || d == null;
	return /* @__PURE__ */ x.jsxs("details", {
		className: "resource-cost",
		children: [
			/* @__PURE__ */ x.jsx("summary", { children: "Estimate cost" }),
			/* @__PURE__ */ x.jsx("p", { children: "Use the same currency or unit for both rates. Blank rates are excluded. Rates stay in this panel until you refresh or close it." }),
			/* @__PURE__ */ x.jsxs("div", {
				className: "resource-grid",
				children: [/* @__PURE__ */ x.jsxs("label", { children: ["Rate per CPU core-hour", /* @__PURE__ */ x.jsx("input", {
					inputMode: "decimal",
					autoComplete: "off",
					"aria-invalid": Number.isNaN(c),
					value: i,
					onChange: (e) => a(e.target.value)
				})] }), /* @__PURE__ */ x.jsxs("label", { children: ["Rate per GiB-hour", /* @__PURE__ */ x.jsx("input", {
					inputMode: "decimal",
					autoComplete: "off",
					"aria-invalid": Number.isNaN(l),
					value: o,
					onChange: (e) => s(e.target.value)
				})] })]
			}),
			Number.isNaN(c) || Number.isNaN(l) ? /* @__PURE__ */ x.jsx("p", {
				role: "alert",
				children: "Use nonnegative rates with a decimal point, up to 24 characters."
			}) : (c != null || l != null) && /* @__PURE__ */ x.jsx("output", { children: u == null && d == null ? "Cost unavailable for the selected rates." : /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsxs("strong", { children: [
				f ? "Partial cost estimate" : "Estimated cost",
				" ·",
				" ",
				st.format((u ?? 0) + (d ?? 0))
			] }), /* @__PURE__ */ x.jsxs("span", { children: [
				"CPU ",
				u == null ? "excluded" : st.format(u),
				" · Memory",
				" ",
				d == null ? "excluded" : st.format(d)
			] })] }) })
		]
	});
}
function ut(e) {
	let t = null;
	for (let { usage: n, limits: r, name: i } of e.containers) {
		if (n?.memory_mib == null || !r.memory_mib) continue;
		let e = n.memory_mib / r.memory_mib;
		(!t || e > t.fraction) && (t = {
			fraction: e,
			name: i
		});
	}
	return t;
}
function dt(e) {
	let t = 0;
	for (let { usage: n } of e.containers) {
		if (n?.cpu_cores == null) return null;
		t += n.cpu_cores;
	}
	return e.containers.length ? t : null;
}
function ft(e) {
	let t = ut(e);
	return t != null && t.fraction >= .9;
}
function pt(e) {
	return e.reasons.some((e) => e.includes("OOMKilled"));
}
function mt(e) {
	return e.containers.some(({ usage: e, requests: t }) => e?.cpu_cores != null && !!t.cpu_cores && e.cpu_cores > t.cpu_cores);
}
function ht({ pods: e, incomplete: t }) {
	let n = e.flatMap((e) => e.containers), r = ct(n, "cpu_cores"), i = ct(n, "memory_mib", 1024), a = e.some(pt), o = e.some(ft), s = e.some(mt), c = n.some(({ usage: e, requests: t }) => e?.cpu_cores != null && !!t.cpu_cores && e.cpu_cores < t.cpu_cores * .25);
	return /* @__PURE__ */ x.jsxs("div", {
		className: "resource-summary",
		children: [
			/* @__PURE__ */ x.jsxs("strong", { children: [
				"Estimated requests · Driver + ",
				e.length - 1,
				" ",
				e.length === 2 ? "executor" : "executors"
			] }),
			/* @__PURE__ */ x.jsxs("div", {
				className: "resource-grid",
				children: [/* @__PURE__ */ x.jsxs("div", { children: ["CPU core-hours", /* @__PURE__ */ x.jsx("strong", { children: r.label })] }), /* @__PURE__ */ x.jsxs("div", { children: ["GiB-hours", /* @__PURE__ */ x.jsx("strong", { children: i.label })] })]
			}),
			/* @__PURE__ */ x.jsx("p", {
				className: "muted",
				children: "Containers counted / inspected. Latest attempts only. Deleted pods and earlier attempts are excluded."
			}),
			/* @__PURE__ */ x.jsx(R, {
				cpu: r,
				memory: i,
				partial: t || e.some((e) => e.restarts !== 0)
			}),
			a ? /* @__PURE__ */ x.jsx("p", { children: "Memory kill recorded. Check container limits, heap and Spark memory overhead before resizing." }) : o && /* @__PURE__ */ x.jsx("p", { children: "Memory reached 90% of a limit. Check peak usage and Spark memory overhead." }),
			s && /* @__PURE__ */ x.jsx("p", { children: "CPU exceeds a request. Check for sustained demand and throttling during busy stages." }),
			c && /* @__PURE__ */ x.jsx("p", { children: "CPU is below 25% of a request. Check task parallelism and skew across busy stages before reducing cores." }),
			/* @__PURE__ */ x.jsx("p", {
				className: "muted",
				children: "Compare several representative samples before changing requests. Missing or stale metrics appear as —."
			})
		]
	});
}
function gt({ container: e, metric: t }) {
	let n = e.usage?.[t], r = e.requests[t], i = e.limits[t], a = n != null && r ? n / r * 100 : null;
	return /* @__PURE__ */ x.jsxs("div", { children: [
		/* @__PURE__ */ x.jsx("span", { children: t === "cpu_cores" ? "CPU cores" : "Memory MiB" }),
		/* @__PURE__ */ x.jsxs("strong", { children: [
			n == null ? "—" : st.format(n),
			" /",
			" ",
			r == null ? "—" : st.format(r)
		] }),
		/* @__PURE__ */ x.jsx("div", {
			className: "resource-track",
			"aria-hidden": "true",
			children: a !== null && /* @__PURE__ */ x.jsx("span", {
				className: a > 100 ? "over-request" : "",
				style: { width: `${Math.min(a, 100)}%` }
			})
		}),
		/* @__PURE__ */ x.jsxs("span", {
			className: "muted",
			children: [
				a == null ? "" : `${st.format(a)}% of request · `,
				"Limit",
				" ",
				i == null ? "—" : st.format(i)
			]
		})
	] });
}
var _t = [
	{
		label: "All pods",
		matches: () => !0
	},
	{
		label: "Memory ≥ 90% of limit",
		matches: ft
	},
	{
		label: "Memory kills",
		matches: pt
	},
	{
		label: "CPU over request",
		matches: mt
	},
	{
		label: "Awaiting a node",
		matches: (e) => e.phase === "Pending" && !e.node,
		hint: "These pending pods have no assigned node. Check Diagnostics for scheduler events."
	},
	{
		label: "Restarted",
		matches: (e) => e.restarts != null && e.restarts > 0,
		hint: "Check previous exit reasons and container logs for repeated failures."
	},
	{
		label: "Failed",
		matches: (e) => e.phase === "Failed"
	},
	{
		label: "Missing usage",
		matches: (e) => e.phase === "Running" && e.containers.some(({ usage: e }) => e?.cpu_cores == null || e.memory_mib == null),
		hint: "Running pods with missing CPU or memory samples. Check metrics access or retry after the next sampling interval."
	}
];
function vt(e, t) {
	if (t === "cpu") {
		let t = dt(e);
		return {
			value: t,
			label: t == null ? "Total CPU unavailable" : `Total CPU · ${st.format(t)} ${t === 1 ? "core" : "cores"}`
		};
	}
	let n = ut(e), r = n ? `Highest measured pressure · ${n.name} · ${st.format(n.fraction * 100)}% of memory limit` : "Memory pressure unavailable";
	return t === "memory" ? {
		value: n?.fraction ?? null,
		label: r
	} : {
		value: t === "restarts" ? e.restarts : null,
		label: n && n.fraction >= .9 ? r : null
	};
}
function yt({ pod: e, highlight: t }) {
	return /* @__PURE__ */ x.jsxs("article", {
		className: "resource-pod",
		children: [
			/* @__PURE__ */ x.jsxs("h4", { children: [
				e.role === "driver" ? "Driver" : "Executor",
				" · ",
				e.name
			] }),
			/* @__PURE__ */ x.jsxs("p", { children: [
				e.phase,
				" · ",
				e.node ?? "No node assigned",
				" · Restarts",
				" ",
				e.restarts ?? "—"
			] }),
			t && /* @__PURE__ */ x.jsx("strong", {
				className: "resource-highlight",
				children: t
			}),
			e.reasons.map((e, t) => /* @__PURE__ */ x.jsx("p", {
				className: "resource-reason",
				children: e
			}, t)),
			/* @__PURE__ */ x.jsx("p", {
				className: "muted",
				children: e.sampled_at ? `Sample ${new Date(e.sampled_at).toLocaleString()} · ${e.window_seconds}s window` : "Usage unavailable"
			}),
			e.containers.map((e) => /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsxs("div", {
				className: "muted",
				children: [e.name, " · Usage / request"]
			}), /* @__PURE__ */ x.jsxs("div", {
				className: "resource-grid",
				children: [/* @__PURE__ */ x.jsx(gt, {
					container: e,
					metric: "cpu_cores"
				}), /* @__PURE__ */ x.jsx(gt, {
					container: e,
					metric: "memory_mib"
				})]
			})] }, e.name))
		]
	});
}
function bt({ pods: e }) {
	let [t, n] = r.useState(""), [i, a] = r.useState(_t[0]), [o, s] = r.useState("snapshot"), c = t.trim().toLowerCase(), l = e.filter((e) => i.matches(e) && [
		e.name,
		e.role,
		e.node,
		e.phase,
		...e.reasons
	].some((e) => e?.toLowerCase().includes(c))).map((e) => ({
		pod: e,
		...vt(e, o)
	}));
	return o !== "snapshot" && l.sort((e, t) => (t.value ?? -1) - (e.value ?? -1)), /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
		e.length > 1 && /* @__PURE__ */ x.jsxs("div", {
			className: "resource-controls",
			children: [
				/* @__PURE__ */ x.jsx("input", {
					type: "search",
					"aria-label": "Filter pod details",
					placeholder: "Pod, role, node, phase or reason",
					value: t,
					onChange: (e) => n(e.target.value)
				}),
				/* @__PURE__ */ x.jsxs("label", { children: ["Pod filter", /* @__PURE__ */ x.jsx("select", {
					value: i.label,
					onChange: (e) => a(_t[e.target.selectedIndex]),
					children: _t.map((t) => /* @__PURE__ */ x.jsxs("option", {
						value: t.label,
						children: [
							t.label,
							" (",
							e.filter(t.matches).length,
							")"
						]
					}, t.label))
				})] }),
				/* @__PURE__ */ x.jsxs("label", { children: ["Sort pods", /* @__PURE__ */ x.jsxs("select", {
					value: o,
					onChange: (e) => s(e.target.value),
					children: [
						/* @__PURE__ */ x.jsx("option", {
							value: "snapshot",
							children: "Snapshot order"
						}),
						/* @__PURE__ */ x.jsx("option", {
							value: "memory",
							children: "Memory pressure ↓"
						}),
						/* @__PURE__ */ x.jsx("option", {
							value: "cpu",
							children: "CPU usage in cores ↓"
						}),
						/* @__PURE__ */ x.jsx("option", {
							value: "restarts",
							children: "Restarts ↓"
						})
					]
				})] })
			]
		}),
		(c || i !== _t[0] || o !== "snapshot") && /* @__PURE__ */ x.jsxs("div", {
			className: "muted",
			role: "status",
			children: [
				/* @__PURE__ */ x.jsxs("p", { children: [
					l.length,
					" of ",
					e.length,
					" pods match. Estimates include all inspected pods."
				] }),
				l.length > 0 && i.hint && /* @__PURE__ */ x.jsx("p", { children: i.hint }),
				o !== "snapshot" && /* @__PURE__ */ x.jsx("p", { children: "Highest first. Unavailable values appear last." })
			]
		}),
		l.map(({ pod: e, label: t }) => /* @__PURE__ */ x.jsx(yt, {
			pod: e,
			highlight: t
		}, e.uid))
	] });
}
function xt({ url: e, app: t }) {
	let [n, i] = r.useState(0), [a, o] = r.useState(null), [s, c] = r.useState(null), { namespace: l, driver_pod: u, driver_uid: f } = t;
	r.useEffect(() => {
		if (!n) return;
		let t = new AbortController(), r = window.setTimeout(() => {
			t.abort(), c("Resource snapshot timed out. Please try again.");
		}, 2e4);
		return async function() {
			let n = await (await p(await fetch(e, {
				signal: t.signal,
				credentials: "same-origin",
				cache: "no-store"
			}))).json(), r = n?.pods?.[0];
			if (n?.namespace !== l || r?.role !== "driver" || r.uid !== f || r.name !== u) throw Error("Driver identity changed. Refresh the application snapshot.");
			t.signal.aborted || o(n);
		}().catch((e) => {
			t.signal.aborted || c(d(e));
		}).finally(() => window.clearTimeout(r)), () => {
			window.clearTimeout(r), t.abort();
		};
	}, [
		n,
		e,
		l,
		u,
		f
	]);
	let m = !!n && !a && !s;
	function h(e) {
		o(null), c(null), i(e);
	}
	return /* @__PURE__ */ x.jsxs("section", {
		className: "resource-panel",
		"aria-label": "Resources and executors",
		children: [
			/* @__PURE__ */ x.jsxs("div", {
				className: "resource-actions",
				children: [/* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					"aria-expanded": !!n,
					onClick: () => h(+!n),
					children: n ? "Hide resources" : "Resources and executors"
				}), !!n && /* @__PURE__ */ x.jsx("button", {
					className: "button button-secondary",
					"aria-disabled": m,
					onClick: () => !m && h(n + 1),
					children: s ? "Retry resources" : "Refresh resources"
				})]
			}),
			m && /* @__PURE__ */ x.jsx("p", {
				role: "status",
				children: "Reading pod requests and usage…"
			}),
			s && /* @__PURE__ */ x.jsx("p", {
				className: "notice notice-error",
				role: "alert",
				children: s
			}),
			a && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
				/* @__PURE__ */ x.jsxs("p", {
					className: "muted",
					children: ["Snapshot · ", new Date(a.observed_at).toLocaleString()]
				}),
				a.incomplete && /* @__PURE__ */ x.jsx("p", {
					className: "notice",
					role: "status",
					children: "Partial snapshot. Some executors could not be verified, read or included within the 20-pod executor limit."
				}),
				/* @__PURE__ */ x.jsx(ht, {
					pods: a.pods,
					incomplete: a.incomplete
				}),
				/* @__PURE__ */ x.jsx(bt, { pods: a.pods })
			] })
		]
	});
}
function St({ config: e, app: t }) {
	if (e.embedded || t.source !== "kubernetes" || !t.namespace || !t.driver_pod || !t.driver_uid) return null;
	let n = new URLSearchParams({ driver_uid: t.driver_uid }), r = a(e.basePath, `/webserver/api/apps/${encodeURIComponent(t.namespace)}/pods/${encodeURIComponent(t.driver_pod)}/resources?${n}`);
	return /* @__PURE__ */ x.jsx(xt, {
		url: r,
		app: t
	}, r);
}
// src/RunReceipt.tsx
function Ct({ run: e }) {
	let { namespace: t, app_id: n, driver_pod: r, driver_uid: i } = e;
	return /* @__PURE__ */ x.jsxs("button", {
		className: "button button-secondary",
		onClick: function() {
			ie(JSON.stringify({
				schema_version: 1,
				run: {
					namespace: t,
					app_id: n,
					driver_pod: r,
					driver_uid: i
				}
			}, null, 2) + "\n", `${n}.json`);
		},
		children: [/* @__PURE__ */ x.jsx(M, { name: "download" }), "Download receipt"]
	});
}
// src/RunView.tsx
function wt(e, t, n) {
	let [i, o] = r.useState(), [s, c] = r.useState(""), [l, u] = r.useState(!1), [d, m] = r.useState(0);
	return r.useEffect(() => {
		let r, i = 0, s = new AbortController();
		async function l() {
			u(!0);
			let l = 0;
			try {
				let r = await (await p(await fetch(a(e, `/webserver/api/apps/${encodeURIComponent(t.namespace)}/pods/${encodeURIComponent(t.driver_pod)}`), {
					cache: "no-store",
					credentials: "same-origin",
					signal: AbortSignal.any([s.signal, AbortSignal.timeout(15e3)])
				}))).json();
				if (s.signal.aborted) return;
				if (r.source !== "kubernetes" || r.namespace !== t.namespace || r.app_id !== t.app_id || r.driver_pod !== t.driver_pod || !r.driver_uid || r.driver_uid !== t.driver_uid || !r.driver_logs) {
					o(void 0), c("The live driver does not match this run. No replacement data is shown.");
					return;
				}
				c(""), o({
					app: r,
					at: /* @__PURE__ */ new Date()
				}), i = 0, ["Succeeded", "Failed"].includes(r.status) || (l = n);
			} catch (e) {
				if (s.signal.aborted) return;
				o(void 0);
				let t = e instanceof f ? e.status : null;
				(t === 429 || t !== null && t >= 500 || e instanceof TypeError || e instanceof DOMException && e.name === "TimeoutError") && n > 0 && i < 3 ? (l = n * 2 ** i++, c(`Unable to verify this driver. Retrying in ${l}s.`)) : c(t === 404 ? "The driver was not found. Its final status is unknown." : "Unable to verify this driver. Check access and refresh to try again.");
			} finally {
				s.signal.aborted || (u(!1), l > 0 && (r = window.setTimeout(d, l * 1e3)));
			}
		}
		function d() {
			document.hidden ? document.addEventListener("visibilitychange", d, {
				once: !0,
				signal: s.signal
			}) : l();
		}
		return d(), () => {
			s.abort(), window.clearTimeout(r);
		};
	}, [
		e,
		t,
		n,
		d
	]), {
		snapshot: i,
		error: s,
		loading: l,
		refresh: () => m((e) => e + 1)
	};
}
function Tt({ app: e, config: t, run: n }) {
	let [i, a] = r.useState("");
	return /* @__PURE__ */ x.jsxs("div", {
		className: "run-actions",
		children: [
			/* @__PURE__ */ x.jsxs("a", {
				className: "button button-secondary",
				href: s(t, e),
				children: [/* @__PURE__ */ x.jsx(M, { name: "logs" }), " Driver logs"]
			}),
			/* @__PURE__ */ x.jsxs("button", {
				className: "button button-secondary",
				onClick: async function() {
					let e = new URL(c(t, n), window.location.origin).href;
					try {
						await navigator.clipboard.writeText(e), a("Run link copied.");
					} catch {
						a("Copy unavailable. Bookmark this page or download the receipt.");
					}
				},
				children: [/* @__PURE__ */ x.jsx(M, { name: "copy" }), " Copy run link"]
			}),
			/* @__PURE__ */ x.jsx(Ct, { run: n }),
			/* @__PURE__ */ x.jsx("span", {
				className: "muted",
				role: "status",
				children: i
			})
		]
	});
}
function Et({ config: e, run: t, transport: n }) {
	let { snapshot: r, error: i, loading: o, refresh: s } = wt(e.basePath, t, e.refreshInterval), c = r?.app, l = c && ["Succeeded", "Failed"].includes(c.status);
	return /* @__PURE__ */ x.jsxs("section", {
		className: "run-view",
		children: [
			/* @__PURE__ */ x.jsxs("header", {
				className: "page-heading",
				children: [/* @__PURE__ */ x.jsxs("div", { children: [
					/* @__PURE__ */ x.jsxs("div", {
						className: "eyebrow",
						children: [t.namespace, " / DRIVER"]
					}),
					/* @__PURE__ */ x.jsx("h1", { children: c?.name || t.app_id }),
					/* @__PURE__ */ x.jsxs("p", {
						className: "page-description",
						children: ["Run identity · ", /* @__PURE__ */ x.jsx("span", {
							className: "mono",
							children: t.driver_uid
						})]
					})
				] }), /* @__PURE__ */ x.jsxs("button", {
					className: "button button-secondary refresh-button",
					disabled: o,
					onClick: s,
					children: [/* @__PURE__ */ x.jsx(M, {
						name: "refresh",
						className: o ? "spinning" : ""
					}), " Refresh"]
				})]
			}),
			i ? /* @__PURE__ */ x.jsx("div", {
				role: "alert",
				className: "notice notice-error",
				children: i
			}) : c ? /* @__PURE__ */ x.jsxs("div", {
				className: "run-card",
				children: [
					/* @__PURE__ */ x.jsxs("div", {
						className: "run-state",
						children: [/* @__PURE__ */ x.jsx(nt, { status: c.status }), /* @__PURE__ */ x.jsxs("span", {
							className: "muted",
							children: [
								/* @__PURE__ */ x.jsx(j, {
									label: "Driver",
									fetchedAt: r.at
								}),
								" ",
								l ? "Live refresh ended." : e.refreshInterval > 0 ? `Updates every ${e.refreshInterval}s.` : "Auto-refresh is off."
							]
						})]
					}),
					/* @__PURE__ */ x.jsx(Tt, {
						app: c,
						config: e,
						run: t
					}),
					/* @__PURE__ */ x.jsx(ot, { selected: c }),
					/* @__PURE__ */ x.jsx(St, {
						config: e,
						app: c
					}),
					/* @__PURE__ */ x.jsx(be, {
						app: c,
						transport: n
					}, c.status)
				]
			}) : /* @__PURE__ */ x.jsx("p", {
				role: "status",
				children: "Verifying driver…"
			}),
			/* @__PURE__ */ x.jsxs("a", {
				className: "text-link",
				href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(t.namespace)}`),
				children: [
					/* @__PURE__ */ x.jsx(M, { name: "back" }),
					" All applications in ",
					t.namespace
				]
			})
		]
	});
}
// src/submitJob.ts
var en = 1048576, tn = "spark-on-k8s/v1", z = "SparkJob", nn = {
	cpu: "1",
	memory: "1024",
	memory_overhead: "512"
}, rn = [
	"IfNotPresent",
	"Always",
	"Never"
];
function an(e, t = "Use a SparkJob JSON template with supported fields.") {
	if (!e) throw Error(t);
}
function on(e, t) {
	let n = 0, r;
	try {
		r = JSON.parse(e, (e, t) => (t && typeof t == "object" && !Array.isArray(t) && (n += Object.keys(t).length), t));
	} catch {
		throw Error(`${t} must be valid JSON.`);
	}
	for (let t of e.matchAll(/"(?:[^"\\]|\\.)*"(\s*:)?/g)) t[1] && n--;
	return an(n === 0, `${t} must have unique keys.`), r;
}
function sn(e, t) {
	return an(e && typeof e == "object" && !Array.isArray(e)), t && an(Object.keys(e).every((e) => t.includes(e)), "Unsupported template fields. Use the remote CLI for jobs with advanced allocation settings."), e;
}
function cn(e, t) {
	return e === void 0 && t !== void 0 ? t : (an(typeof e == "string" && e.trim() && !/[\r\n]/.test(e)), e);
}
function ln(e, t = 0) {
	return an(typeof e == "number" && Number.isSafeInteger(e) && e >= t, `Enter a whole number of at least ${t} for each resource or count.`), String(e);
}
function un(e = {}) {
	let t = sn(e, Object.keys(nn));
	return {
		cpu: t.cpu === void 0 ? nn.cpu : ln(t.cpu, 1),
		memory: t.memory === void 0 ? nn.memory : ln(t.memory, 1),
		memory_overhead: t.memory_overhead === void 0 ? nn.memory_overhead : ln(t.memory_overhead)
	};
}
var dn = [
	"spark.sql.shuffle.partitions",
	"spark.default.parallelism",
	"spark.sql.adaptive.enabled",
	"spark.sql.adaptive.coalescePartitions.enabled",
	"spark.sql.autoBroadcastJoinThreshold",
	"spark.sql.broadcastTimeout",
	"spark.sql.session.timeZone"
];
function fn(e) {
	let t = e.app_arguments === void 0 ? [] : e.app_arguments;
	an(Array.isArray(t) && t.every((e) => typeof e == "string"), "Arguments must be a JSON list of strings, such as [\"--date\", \"2026-04-15\"].");
	let n = sn(e.spark_conf === void 0 ? {} : e.spark_conf);
	an(Object.entries(n).every(([e, t]) => dn.includes(e) && (typeof t == "string" || typeof t == "boolean" || Number.isSafeInteger(t))), "Use supported Spark tuning keys with string, integer or boolean values.");
	let r = sn(e.driver_labels === void 0 ? {} : e.driver_labels);
	return an(Object.values(r).every((e) => typeof e == "string"), "Label values must be strings."), {
		...t.length && { app_arguments: t },
		...Object.keys(n).length && { spark_conf: n },
		...Object.keys(r).length && { driver_labels: r }
	};
}
function pn(e, t) {
	let n = sn(on(e, "Template"), [
		"apiVersion",
		"kind",
		"metadata",
		"spec"
	]);
	an(n.apiVersion === tn && n.kind === z);
	let r = cn(sn(n.metadata, ["name"]).name), i = sn(n.spec, [
		"image",
		"app_path",
		"namespace",
		"service_account",
		"class_name",
		"image_pull_policy",
		"max_runtime",
		"app_arguments",
		"spark_conf",
		"driver_labels",
		"driver_resources",
		"executor_resources",
		"executor_instances"
	]), a = cn(i.namespace, "default");
	an((!t.namespaces || t.namespaces.includes(a)) && (t.namespaceEditable !== !1 || a === t.namespace), "This template uses a namespace outside the current console scope.");
	let o = cn(i.service_account, "spark");
	an([
		r,
		a,
		o
	].every((e) => e.length <= 63), "Job name, namespace and service account must each be at most 63 characters.");
	let s = cn(i.image_pull_policy, rn[0]);
	an(rn.includes(s));
	let c = sn(i.executor_instances === void 0 ? {} : i.executor_instances, [
		"initial",
		"min",
		"max"
	]), l = c.max !== void 0 || c.min !== void 0, u = c.min === void 0 ? "0" : ln(c.min);
	an(!l || c.max !== void 0, "Dynamic allocation requires a maximum executor count.");
	let d = fn(i);
	return {
		name: r,
		namespace: a,
		image: cn(i.image),
		app_path: cn(i.app_path),
		service_account: o,
		class_name: cn(i.class_name, ""),
		image_pull_policy: s,
		max_runtime: i.max_runtime === void 0 ? "" : ln(i.max_runtime, 1),
		driver_resources: un(i.driver_resources),
		executor_resources: un(i.executor_resources),
		dynamic: l,
		min: u,
		max: l ? ln(c.max) : "4",
		initial: c.initial === void 0 ? l ? u : "2" : ln(c.initial),
		app_arguments: JSON.stringify(d.app_arguments) ?? "",
		spark_conf: JSON.stringify(d.spark_conf) ?? "",
		driver_labels: JSON.stringify(d.driver_labels) ?? ""
	};
}
function mn(e) {
	return {
		cpu: +e.cpu,
		memory: +e.memory,
		memory_overhead: +e.memory_overhead
	};
}
function hn(e) {
	let { name: t, namespace: n, image: r, app_path: i, service_account: a, class_name: o, image_pull_policy: s, max_runtime: c, initial: l, dynamic: u, min: d, max: f, app_arguments: p, spark_conf: m, driver_labels: h } = e;
	an(!u || +d <= +l && +l <= +f, "Initial executors must fall between the minimum and maximum.");
	let g = {
		namespace: n,
		service_account: a,
		image: r,
		app_path: i,
		image_pull_policy: s,
		...o && { class_name: o },
		...c && { max_runtime: +c },
		driver_resources: mn(e.driver_resources),
		executor_resources: mn(e.executor_resources),
		executor_instances: {
			initial: +l,
			...u && {
				min: +d,
				max: +f
			}
		},
		...fn({
			app_arguments: on(p || "[]", "Arguments"),
			spark_conf: on(m || "{}", "Spark configuration"),
			driver_labels: on(h || "{}", "Driver labels")
		})
	}, _ = {
		apiVersion: tn,
		kind: z,
		metadata: { name: t },
		spec: g
	}, v = JSON.stringify(_, null, 2) + "\n";
	return an(new Blob([v]).size <= en, "The job exceeds the 1 MiB request limit."), {
		json: v,
		job: _
	};
}
function gn(e) {
	let t = (e) => JSON.stringify(e).replace(/[\u007f-\u009f\u2028\u2029\ufffe\uffff]/g, (e) => "\\u" + e.charCodeAt(0).toString(16).padStart(4, "0"));
	return [
		`apiVersion: ${tn}`,
		`kind: ${z}`,
		"metadata:",
		`  name: ${t(e.metadata.name)}`,
		"spec:",
		...Object.entries(e.spec).map(([e, n]) => `  ${e}: ${t(n)}`),
		""
	].join("\n");
}
var _n = class extends Error {};
async function vn(e, t, n, r) {
	let i = await fetch(a(e.basePath, "/jobs/v1/" + n), {
		method: "POST",
		headers: { "Content-Type": "application/json" },
		body: t.json,
		signal: AbortSignal.timeout(3e4),
		credentials: "same-origin",
		mode: "same-origin",
		redirect: "error"
	});
	r(i.headers.get("X-Request-ID"));
	let o = await i.json();
	if (o.schema_version !== 1) throw Error();
	if ((i.status === 403 && o.error?.code === "policy_denied" || i.status === 422 && o.error?.code === "invalid_job") && typeof o.error.message == "string" && o.error.message) throw new _n(o.error.message);
	let s = n === "plan", c = s ? o.plan : o.run, { spec: l } = t.job;
	if (i.status !== (s ? 200 : 201) || o.operation !== n || o.error !== null || c?.namespace !== l.namespace || typeof c.app_id != "string" || !/^[a-z][a-z0-9-]{0,54}[a-z0-9]$/.test(c.app_id) || c.driver_pod !== c.app_id + "-driver") throw Error();
	if (!s) {
		let { namespace: e, app_id: t, driver_pod: n, driver_uid: r } = c;
		if (r !== void 0 && (typeof r != "string" || !r.trim())) throw Error();
		return {
			namespace: e,
			app_id: t,
			driver_pod: n,
			driver_uid: r
		};
	}
	let { resources: u, capacity: d } = c, f = Array.isArray(u) ? u.filter((e) => e.kind === "Pod") : [], p = f[0];
	if (c.schema_version !== 1 || c.preview !== !0 || f.length !== 1 || p.metadata.namespace !== l.namespace || p.metadata.name !== c.driver_pod || p.spec.serviceAccountName !== l.service_account || p.spec.containers[0].image !== l.image) throw Error();
	let m = d?.total_requests?.maximum;
	return {
		resources: u,
		peak: Number.isFinite(m?.cpu_cores) && Number.isFinite(m?.memory_mib) ? m : void 0
	};
}
// src/Submit.tsx
var yn = "button button-secondary", bn = "button submit-primary", xn = {
	type: "number",
	required: !0,
	min: 0,
	max: 2 ** 53 - 1
}, Sn = {
	required: !0,
	maxLength: 63,
	pattern: "[a-z0-9]([a-z0-9\\-]*[a-z0-9])?",
	title: "Use lowercase letters, digits and internal hyphens."
};
function Cn({ draft: e }) {
	let { driver_resources: t, executor_resources: n, initial: r, min: i, max: a, dynamic: o } = e, s = +(o ? a : r), c = +t.cpu + s * +n.cpu, l = +t.memory + +t.memory_overhead + s * (+n.memory + +n.memory_overhead), u = [t, n].every((e) => +e.cpu >= 1 && +e.memory >= 1 && e.memory_overhead && +e.memory_overhead >= 0) && r && +r >= 0 && (!o || i && a && +i >= 0 && +i <= +r && +r <= +a) && [
		c,
		l,
		s,
		+r,
		...o ? [+i] : [],
		...Object.values(t).map(Number),
		...Object.values(n).map(Number)
	].every(Number.isSafeInteger);
	return /* @__PURE__ */ x.jsxs("section", {
		className: "submit-card submit-estimate",
		children: [
			/* @__PURE__ */ x.jsxs("h2", { children: [/* @__PURE__ */ x.jsx(M, { name: "layers" }), "Estimated peak"] }),
			/* @__PURE__ */ x.jsxs("dl", { children: [
				/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "CPU cores" }), /* @__PURE__ */ x.jsx("dd", { children: u ? c.toLocaleString() : "—" })] }),
				/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Memory · MiB" }), /* @__PURE__ */ x.jsx("dd", { children: u ? l.toLocaleString() : "—" })] }),
				/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Executors" }), /* @__PURE__ */ x.jsx("dd", { children: u ? s.toLocaleString() : "—" })] })
			] }),
			/* @__PURE__ */ x.jsxs("p", { children: [
				"Includes the driver, ",
				o ? "maximum" : "fixed",
				" executor count and memory overhead. Quota availability is unknown."
			] })
		]
	});
}
function wn({ config: e }) {
	let [t, n] = r.useState(() => function(e) {
		return {
			name: "",
			namespace: e,
			service_account: "spark",
			image: "",
			app_path: "",
			image_pull_policy: rn[0],
			class_name: "",
			max_runtime: "",
			driver_resources: nn,
			executor_resources: nn,
			dynamic: !1,
			initial: "2",
			min: "0",
			max: "4",
			app_arguments: "",
			driver_labels: "",
			spark_conf: ""
		};
	}(e.namespace)), [i, o] = r.useState(""), [s, l] = r.useState(!1), u = r.useRef(!1), [f, p] = r.useState(), [m, h] = r.useState(), [g, _] = r.useState(null), v = r.useRef(null), y = r.useRef(null), b = r.useRef(null), S = e.namespaceEditable === !1 ? [e.namespace] : e.namespaces;
	function C(e) {
		u.current || (p(void 0), o(""), _(null), n({
			...t,
			...e
		}));
	}
	function w(e) {
		return {
			value: t[e],
			onChange: ({ target: t }) => C({ [e]: t.value })
		};
	}
	async function T(r) {
		if (u.current || r === "submit" && !f || (r === "json" || r === "yaml") && !y.current?.reportValidity()) return;
		u.current = !0, l(!0), o(""), _(null);
		let i = !1, a = !1;
		try {
			if (r instanceof File) {
				if (r.size > 1048576) throw Error("Choose a JSON template up to 1 MiB.");
				n(pn(await r.text(), e));
				return;
			}
			let o = f?.request ?? hn(t);
			if (r === "json" || r === "yaml") {
				ie(r === "json" ? o.json : gn(o.job), `${t.name}.${r}`);
				return;
			}
			i = !0;
			let s = await vn(e, o, r, _);
			"resources" in s ? p({
				request: o,
				preview: s
			}) : (a = !0, h(s));
		} catch (e) {
			if (p(void 0), r === "submit" && !(e instanceof _n)) a = !0, h("unknown");
			else {
				let t = i && !(e instanceof _n);
				o(t ? "Could not verify the plan. Check your gateway connection and access." : d(e)), requestAnimationFrame(() => b.current?.focus());
			}
		} finally {
			l(!1), u.current = a;
		}
	}
	let E = g && /* @__PURE__ */ x.jsxs("p", {
		className: "mono",
		children: ["Request ID · ", g]
	});
	if (m) {
		let n = m === "unknown";
		return /* @__PURE__ */ x.jsxs("section", {
			className: "submit-card submit-result",
			role: n ? "alert" : "status",
			children: [
				/* @__PURE__ */ x.jsxs("div", {
					className: "eyebrow",
					children: [
						t.namespace,
						" / ",
						t.name
					]
				}),
				/* @__PURE__ */ x.jsx("h1", { children: n ? "Submission outcome unknown" : "Job submitted" }),
				n ? /* @__PURE__ */ x.jsx("p", { children: "The job may already be running. Inspect existing applications and ask an operator to check for partial resources before retrying." }) : /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsxs("p", { children: ["Application ID · ", /* @__PURE__ */ x.jsx("strong", { children: m.app_id })] }), /* @__PURE__ */ x.jsxs("p", { children: ["Driver pod · ", m.driver_pod] })] }),
				E,
				!n && !m.driver_uid && /* @__PURE__ */ x.jsx("p", { children: "The server did not return a driver UID. A verified receipt is unavailable." }),
				/* @__PURE__ */ x.jsxs("div", {
					className: "submit-buttons",
					children: [
						!n && m.driver_uid && /* @__PURE__ */ x.jsxs("a", {
							className: bn,
							href: c(e, {
								...m,
								driver_uid: m.driver_uid
							}),
							children: ["View this run ", /* @__PURE__ */ x.jsx(M, { name: "arrow" })]
						}),
						/* @__PURE__ */ x.jsxs("a", {
							className: !n && m.driver_uid ? yn : bn,
							href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(t.namespace)}`),
							children: ["View applications ", /* @__PURE__ */ x.jsx(M, { name: "arrow" })]
						}),
						!n && m.driver_uid && /* @__PURE__ */ x.jsx(Ct, { run: {
							...m,
							driver_uid: m.driver_uid
						} })
					]
				})
			]
		});
	}
	return /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
		/* @__PURE__ */ x.jsxs("header", {
			className: "page-heading submit-heading",
			children: [
				/* @__PURE__ */ x.jsxs("div", { children: [
					/* @__PURE__ */ x.jsx("div", {
						className: "eyebrow",
						children: "SPARK JOBS"
					}),
					/* @__PURE__ */ x.jsxs("h1", { children: ["Submit a job", /* @__PURE__ */ x.jsx("span", {
						className: "heading-dot",
						children: "."
					})] }),
					/* @__PURE__ */ x.jsx("p", {
						className: "page-description",
						children: "Build a SparkJob and review the server plan before starting a run."
					})
				] }),
				/* @__PURE__ */ x.jsxs("button", {
					className: yn,
					disabled: s,
					onClick: () => v.current?.click(),
					children: [/* @__PURE__ */ x.jsx(M, { name: "logs" }), "Import JSON template"]
				}),
				/* @__PURE__ */ x.jsx("input", {
					hidden: !0,
					ref: v,
					type: "file",
					accept: ".json,application/json",
					"aria-label": "JSON template",
					onChange: (e) => {
						let t = e.target.files?.[0];
						e.target.value = "", t && T(t);
					}
				})
			]
		}),
		/* @__PURE__ */ x.jsxs("form", {
			className: "submit-layout",
			ref: y,
			autoComplete: "off",
			onSubmit: (e) => {
				e.preventDefault(), T("plan");
			},
			children: [/* @__PURE__ */ x.jsxs("fieldset", {
				disabled: s || !!f,
				className: "submit-fields",
				children: [
					/* @__PURE__ */ x.jsxs("section", {
						className: "submit-card",
						children: [/* @__PURE__ */ x.jsxs("h2", { children: [/* @__PURE__ */ x.jsx(M, { name: "grid" }), "Application"] }), /* @__PURE__ */ x.jsxs("div", {
							className: "submit-grid",
							children: [
								/* @__PURE__ */ x.jsxs("label", {
									className: "submit-span",
									children: ["Job name", /* @__PURE__ */ x.jsx("input", {
										...w("name"),
										...Sn,
										pattern: "[a-z]([a-z0-9\\-]*[a-z0-9])?",
										title: "Start with a lowercase letter. Use lowercase letters, digits and internal hyphens.",
										placeholder: "daily-report"
									})]
								}),
								/* @__PURE__ */ x.jsxs("label", { children: ["Namespace", S ? /* @__PURE__ */ x.jsx("select", {
									...w("namespace"),
									disabled: S.length === 1,
									required: !0,
									children: S.map((e) => /* @__PURE__ */ x.jsx("option", { children: e }, e))
								}) : /* @__PURE__ */ x.jsx("input", {
									...w("namespace"),
									...Sn
								})] }),
								/* @__PURE__ */ x.jsxs("label", { children: ["Service account", /* @__PURE__ */ x.jsx("input", {
									...w("service_account"),
									...Sn
								})] }),
								/* @__PURE__ */ x.jsxs("label", {
									className: "submit-span",
									children: ["Container image", /* @__PURE__ */ x.jsx("input", {
										...w("image"),
										required: !0,
										pattern: "\\S+",
										placeholder: "registry.example.com/data/report:1.0"
									})]
								}),
								/* @__PURE__ */ x.jsxs("label", {
									className: "submit-span",
									children: ["Application path", /* @__PURE__ */ x.jsx("input", {
										...w("app_path"),
										required: !0,
										pattern: "local:///.+",
										placeholder: "local:///opt/jobs/report.py",
										title: "Use a local:/// path inside the image."
									})]
								}),
								/* @__PURE__ */ x.jsxs("label", { children: ["Java class (optional)", /* @__PURE__ */ x.jsx("input", {
									...w("class_name"),
									placeholder: "com.example.Report"
								})] }),
								/* @__PURE__ */ x.jsxs("label", { children: ["Image pull policy", /* @__PURE__ */ x.jsx("select", {
									...w("image_pull_policy"),
									children: rn.map((e) => /* @__PURE__ */ x.jsx("option", { children: e }, e))
								})] })
							]
						})]
					}),
					/* @__PURE__ */ x.jsxs("section", {
						className: "submit-card",
						children: [
							/* @__PURE__ */ x.jsxs("h2", { children: [/* @__PURE__ */ x.jsx(M, { name: "layers" }), "Resources"] }),
							["driver_resources", "executor_resources"].map((e) => {
								let n = e === "driver_resources" ? "Driver" : "Per executor";
								return /* @__PURE__ */ x.jsxs("div", {
									className: "submit-grid submit-resources",
									children: [/* @__PURE__ */ x.jsx("strong", { children: n }), [
										"cpu",
										"memory",
										"memory_overhead"
									].map((r, i) => {
										let a = [
											"Cores",
											"Memory (MiB)",
											"Overhead (MiB)"
										][i];
										return /* @__PURE__ */ x.jsxs("label", { children: [a, /* @__PURE__ */ x.jsx("input", {
											...xn,
											min: i === 2 ? 0 : 1,
											"aria-label": n + " " + a,
											value: t[e][r],
											onChange: (n) => C({ [e]: {
												...t[e],
												[r]: n.target.value
											} })
										})] }, r);
									})]
								}, e);
							}),
							/* @__PURE__ */ x.jsxs("div", {
								className: "submit-grid",
								children: [
									/* @__PURE__ */ x.jsxs("label", { children: ["Allocation", /* @__PURE__ */ x.jsxs("select", {
										value: t.dynamic ? "dynamic" : "fixed",
										onChange: (e) => C({ dynamic: e.target.value === "dynamic" }),
										children: [/* @__PURE__ */ x.jsx("option", {
											value: "fixed",
											children: "Fixed"
										}), /* @__PURE__ */ x.jsx("option", {
											value: "dynamic",
											children: "Dynamic"
										})]
									})] }),
									/* @__PURE__ */ x.jsxs("label", { children: [t.dynamic ? "Initial executors" : "Executors", /* @__PURE__ */ x.jsx("input", {
										...xn,
										...w("initial")
									})] }),
									t.dynamic && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsxs("label", { children: ["Minimum executors", /* @__PURE__ */ x.jsx("input", {
										...xn,
										...w("min")
									})] }), /* @__PURE__ */ x.jsxs("label", { children: ["Maximum executors", /* @__PURE__ */ x.jsx("input", {
										...xn,
										...w("max")
									})] })] }),
									/* @__PURE__ */ x.jsxs("label", {
										className: "submit-span",
										children: ["Driver deadline (seconds, optional)", /* @__PURE__ */ x.jsx("input", {
											type: "number",
											min: 1,
											max: 2592e3,
											...w("max_runtime"),
											placeholder: "No deadline"
										})]
									})
								]
							})
						]
					}),
					/* @__PURE__ */ x.jsxs("section", {
						className: "submit-card",
						children: [
							/* @__PURE__ */ x.jsxs("h2", { children: [/* @__PURE__ */ x.jsx(M, { name: "terminal" }), "Arguments and settings"] }),
							/* @__PURE__ */ x.jsx("p", { children: "Optional JSON values must match the server policy. Keep credentials and secrets out of the job and its downloads." }),
							/* @__PURE__ */ x.jsxs("label", { children: ["Arguments", /* @__PURE__ */ x.jsx("textarea", {
								rows: 2,
								...w("app_arguments"),
								placeholder: "[\"--date\", \"2026-04-15\"]"
							})] }),
							/* @__PURE__ */ x.jsxs("label", { children: ["Spark configuration", /* @__PURE__ */ x.jsx("textarea", {
								rows: 2,
								...w("spark_conf"),
								placeholder: "{\"spark.sql.shuffle.partitions\": 16}"
							})] }),
							/* @__PURE__ */ x.jsxs("label", { children: ["Required driver labels", /* @__PURE__ */ x.jsx("textarea", {
								rows: 2,
								...w("driver_labels"),
								placeholder: "{\"cost-center\": \"cc-1001\"}"
							})] })
						]
					})
				]
			}), /* @__PURE__ */ x.jsxs("aside", {
				className: "submit-aside",
				children: [/* @__PURE__ */ x.jsx(Cn, { draft: t }), /* @__PURE__ */ x.jsxs("section", {
					className: "submit-card",
					children: [
						/* @__PURE__ */ x.jsxs("button", {
							type: "submit",
							className: bn,
							disabled: s || !!f,
							children: [
								s && !f ? "Working…" : "Plan job",
								" ",
								/* @__PURE__ */ x.jsx(M, { name: "arrow" })
							]
						}),
						/* @__PURE__ */ x.jsx("p", { children: "Checks the job against policy without creating Kubernetes resources." }),
						i && /* @__PURE__ */ x.jsxs("div", {
							role: "alert",
							ref: b,
							tabIndex: -1,
							children: [i, E]
						}),
						/* @__PURE__ */ x.jsxs("div", {
							className: "submit-buttons",
							children: [/* @__PURE__ */ x.jsxs("button", {
								type: "button",
								className: yn,
								disabled: s,
								onClick: () => T("json"),
								children: [/* @__PURE__ */ x.jsx(M, { name: "download" }), "JSON template"]
							}), /* @__PURE__ */ x.jsxs("button", {
								type: "button",
								className: yn,
								disabled: s,
								onClick: () => T("yaml"),
								children: [/* @__PURE__ */ x.jsx(M, { name: "download" }), "YAML"]
							})]
						})
					]
				})]
			})]
		}),
		f && /* @__PURE__ */ x.jsxs(N, {
			title: "Review job plan",
			className: "submit-review",
			onClose: () => {
				u.current || p(void 0);
			},
			children: [
				/* @__PURE__ */ x.jsx("p", { children: "Policy checks passed. Submission starts a new run with its own application ID." }),
				/* @__PURE__ */ x.jsxs("dl", { children: [
					/* @__PURE__ */ x.jsx("dt", { children: "Job" }),
					/* @__PURE__ */ x.jsx("dd", { children: t.name }),
					/* @__PURE__ */ x.jsx("dt", { children: "Namespace" }),
					/* @__PURE__ */ x.jsx("dd", { children: t.namespace }),
					/* @__PURE__ */ x.jsx("dt", { children: "Service account" }),
					/* @__PURE__ */ x.jsx("dd", { children: t.service_account }),
					/* @__PURE__ */ x.jsx("dt", { children: "Image" }),
					/* @__PURE__ */ x.jsx("dd", { children: t.image }),
					/* @__PURE__ */ x.jsx("dt", { children: "Application" }),
					/* @__PURE__ */ x.jsx("dd", { children: t.app_path }),
					/* @__PURE__ */ x.jsx("dt", { children: "Server peak" }),
					/* @__PURE__ */ x.jsx("dd", { children: f.preview.peak ? `${f.preview.peak.cpu_cores} cores · ${f.preview.peak.memory_mib} MiB` : "Unavailable" })
				] }),
				/* @__PURE__ */ x.jsxs("details", { children: [/* @__PURE__ */ x.jsx("summary", { children: "Review exact job JSON" }), /* @__PURE__ */ x.jsx("pre", { children: f.request.json })] }),
				/* @__PURE__ */ x.jsxs("details", { children: [/* @__PURE__ */ x.jsx("summary", { children: "Planned Kubernetes resources" }), /* @__PURE__ */ x.jsx("pre", { children: JSON.stringify(f.preview.resources, null, 2) })] }),
				/* @__PURE__ */ x.jsxs("div", {
					className: "dialog-actions",
					children: [/* @__PURE__ */ x.jsx("button", {
						className: yn,
						disabled: s,
						onClick: () => p(void 0),
						children: "Back to edit"
					}), /* @__PURE__ */ x.jsxs("button", {
						className: bn,
						disabled: s,
						onClick: () => T("submit"),
						children: [/* @__PURE__ */ x.jsx(M, { name: "play" }), s ? "Submitting…" : "Submit job"]
					})]
				})
			]
		})
	] });
}
// src/ConnectServers.tsx
var Tn = "/webserver/api/connect", En = 900, er = [
	"Running",
	"Pending",
	"Failed",
	"Succeeded",
	"Deleting",
	"Unknown"
];
function tr(e) {
	return e.status === "deleting" ? "Deleting" : e.driver_phase || "Unknown";
}
function nr(e, t) {
	return e.status === "terminated" || e.status === "deleting" || e.max_runtime == null || e.remaining_seconds == null ? 1e400 : t + e.remaining_seconds * 1e3;
}
function rr(e, t) {
	let n = Math.max(e.observed, t);
	return Math.max(0, Math.ceil((e.deadline - n) / 1e3));
}
function ir(e) {
	if (e < 60) return `${e}s`;
	if (e < 3600) return `${Math.floor(e / 60)}m`;
	let t = Math.floor(e / 3600);
	return t >= 24 ? `${Math.floor(t / 24)}d ${t % 24}h` : `${t}h ${Math.floor(e / 60) % 60}m`;
}
function ar({ server: e, now: t }) {
	let { max_runtime: n, status: r } = e;
	if (n == null) return /* @__PURE__ */ x.jsx("span", {
		className: "muted",
		children: "No runtime limit"
	});
	if (r === "terminated" || r === "deleting") return /* @__PURE__ */ x.jsxs("span", { children: [ir(n), " limit"] });
	if (!Number.isFinite(e.deadline)) return /* @__PURE__ */ x.jsxs("span", { children: [ir(n), " limit · Deadline unknown"] });
	let i = rr(e, t);
	return /* @__PURE__ */ x.jsxs("div", {
		className: i <= En ? "connect-warning" : "",
		children: [
			/* @__PURE__ */ x.jsx("strong", { children: i ? `${ir(i)} left` : "Deadline reached" }),
			" ·",
			" ",
			ir(n),
			" limit",
			/* @__PURE__ */ x.jsx("progress", {
				"aria-label": "Runtime used",
				max: n,
				value: n - i
			})
		]
	});
}
function or({ config: e, onNamespaceChange: t }) {
	let { namespace: n } = e, [i, o] = r.useState(n), [s, c] = r.useState([]), [l, u] = r.useState(""), [f, m] = r.useState("all"), [h, g] = r.useState(!1), [_, v] = r.useState("default"), [y, b] = r.useState(null), [S, C] = r.useState(!1), [w, T] = r.useState(null), [E, D] = r.useState(!0), [O, ee] = r.useState(""), [k, A] = r.useState(""), [j, te] = r.useState(Date.now), ne = r.useRef(null), N = r.useCallback(async (t) => {
		ne.current?.abort();
		let r = new AbortController();
		ne.current = r, D(!0), ee(""), t || (b(null), c([]));
		try {
			let i = new URLSearchParams({ namespace: n });
			t && i.set("continue_from", t);
			let o = await (await p(await fetch(a(e.basePath, Tn + "?" + i), {
				signal: AbortSignal.any([r.signal, AbortSignal.timeout(3e4)]),
				credentials: "same-origin"
			}))).json();
			if (r.signal.aborted) return;
			if (!Array.isArray(o?.items) || o.items.some((e) => e?.namespace !== n || typeof e.app_id != "string" || typeof e.driver_uid != "string" || !e.driver_uid)) throw Error("Invalid server list for this namespace.");
			let s = Date.now(), l = o.items.map((e) => ({
				...e,
				observed: s,
				deadline: nr(e, s)
			}));
			c((e) => t ? [...e, ...l] : l), b(o.next_cursor), C(o.allow_delete === !0 && e.allowDelete), te(s);
		} catch (e) {
			r.signal.aborted || ee(d(e));
		} finally {
			r.signal.aborted || D(!1);
		}
	}, [
		e.basePath,
		n,
		e.allowDelete
	]);
	r.useEffect(() => {
		N();
		let e = window.setInterval(() => te(Date.now()), 1e4);
		return () => {
			ne.current?.abort(), window.clearInterval(e);
		};
	}, [N]);
	let P = r.useMemo(() => _ === "deadline" ? [...s].sort((e, t) => e.deadline - t.deadline) : s, [s, _]), re = l.trim().toLowerCase(), ie = P.filter((e) => rr(e, j) <= En), ae = (h ? ie : P).filter((e) => (f === "all" || tr(e) === f) && (!re || e.app_id.toLowerCase().includes(re) || e.name?.toLowerCase().includes(re))), oe = !!re || f !== "all" || h;
	return /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
		/* @__PURE__ */ x.jsxs("header", {
			className: "page-heading",
			children: [/* @__PURE__ */ x.jsxs("div", { children: [
				/* @__PURE__ */ x.jsx("div", {
					className: "eyebrow",
					children: "SPARK ON KUBERNETES"
				}),
				/* @__PURE__ */ x.jsxs("h1", {
					tabIndex: -1,
					children: ["Spark Connect", /* @__PURE__ */ x.jsx("span", {
						className: "heading-dot",
						children: "."
					})]
				}),
				/* @__PURE__ */ x.jsx("p", {
					className: "page-description",
					children: "Inspect labeled server drivers. Verify a receipt to check Services and session activity."
				})
			] }), /* @__PURE__ */ x.jsxs("button", {
				className: "button button-secondary refresh-button",
				disabled: E,
				onClick: () => {
					A(""), N();
				},
				children: [/* @__PURE__ */ x.jsx(M, {
					name: "refresh",
					className: E ? "spinning" : ""
				}), " Refresh"]
			})]
		}),
		/* @__PURE__ */ x.jsxs("div", {
			className: "scope-bar connect-scope",
			children: [e.namespaceEditable === !1 ? /* @__PURE__ */ x.jsxs("span", {
				className: "namespace-label",
				children: ["Namespace ", /* @__PURE__ */ x.jsx("strong", { children: n })]
			}) : /* @__PURE__ */ x.jsxs("form", {
				className: "namespace-form",
				onSubmit: (e) => {
					e.preventDefault(), t(i);
				},
				children: [/* @__PURE__ */ x.jsxs("label", {
					htmlFor: "connect-scope",
					children: [/* @__PURE__ */ x.jsx(M, { name: "layers" }), " Namespace"]
				}), e.namespaces?.length ? /* @__PURE__ */ x.jsx("select", {
					id: "connect-scope",
					value: n,
					onChange: (e) => t(e.target.value),
					children: e.namespaces.map((e) => /* @__PURE__ */ x.jsx("option", { children: e }, e))
				}) : /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsx("input", {
					id: "connect-scope",
					value: i,
					onChange: (e) => o(e.target.value),
					maxLength: 63,
					pattern: "[a-z0-9](([a-z0-9]|-)*[a-z0-9])?",
					required: !0,
					autoComplete: "off",
					spellCheck: !1
				}), /* @__PURE__ */ x.jsx("button", {
					type: "submit",
					className: "button button-small button-secondary",
					disabled: !i || i === n,
					children: "Apply"
				})] })]
			}), /* @__PURE__ */ x.jsxs("button", {
				className: `button button-small ${h ? "button-active" : "button-secondary"}`,
				"aria-pressed": h,
				onClick: () => g(!h),
				children: [
					/* @__PURE__ */ x.jsx(M, { name: "clock" }),
					" 15 min left or less · ",
					ie.length,
					" loaded"
				]
			})]
		}),
		k && /* @__PURE__ */ x.jsx("p", {
			role: "status",
			className: "notice notice-info",
			children: k
		}),
		O && /* @__PURE__ */ x.jsx("p", {
			role: "alert",
			className: "notice notice-error",
			children: O
		}),
		!O && !s.length && !y && !E && /* @__PURE__ */ x.jsxs("div", {
			role: "status",
			className: "empty-state",
			children: [
				"No Connect drivers found in ",
				n,
				"."
			]
		}),
		s.length > 0 && /* @__PURE__ */ x.jsxs("section", {
			className: "applications-card connect-list",
			"aria-label": "Connect servers",
			children: [
				/* @__PURE__ */ x.jsxs("div", {
					className: "table-toolbar application-controls",
					children: [/* @__PURE__ */ x.jsxs("div", {
						className: "section-title",
						children: [/* @__PURE__ */ x.jsx("h2", { children: "Servers" }), /* @__PURE__ */ x.jsxs("span", {
							className: "count-pill",
							role: "status",
							children: [
								oe && `${ae.length} of `,
								s.length,
								" loaded",
								y ? " · More available" : ""
							]
						})]
					}), /* @__PURE__ */ x.jsxs("div", {
						className: "table-filters",
						children: [
							/* @__PURE__ */ x.jsxs("label", {
								className: "search-field",
								children: [
									/* @__PURE__ */ x.jsx(M, { name: "search" }),
									/* @__PURE__ */ x.jsx("span", {
										className: "sr-only",
										children: "Search loaded Connect servers"
									}),
									/* @__PURE__ */ x.jsx("input", {
										type: "search",
										placeholder: "Name or application ID…",
										value: l,
										onChange: (e) => u(e.target.value)
									})
								]
							}),
							/* @__PURE__ */ x.jsxs("label", {
								className: "status-select",
								children: [/* @__PURE__ */ x.jsx("span", {
									className: "sr-only",
									children: "Filter by driver status"
								}), /* @__PURE__ */ x.jsxs("select", {
									value: f,
									onChange: (e) => m(e.target.value),
									children: [/* @__PURE__ */ x.jsx("option", {
										value: "all",
										children: "All statuses"
									}), er.map((e) => /* @__PURE__ */ x.jsx("option", { children: e }, e))]
								})]
							}),
							/* @__PURE__ */ x.jsxs("label", {
								className: "status-select",
								children: [/* @__PURE__ */ x.jsx("span", {
									className: "sr-only",
									children: "Sort loaded Connect servers"
								}), /* @__PURE__ */ x.jsxs("select", {
									value: _,
									onChange: (e) => v(e.target.value),
									children: [/* @__PURE__ */ x.jsx("option", {
										value: "default",
										children: "Default order"
									}), /* @__PURE__ */ x.jsx("option", {
										value: "deadline",
										children: "Deadline first"
									})]
								})]
							})
						]
					})]
				}),
				!ae.length && /* @__PURE__ */ x.jsxs("div", {
					className: "empty-state",
					children: [
						/* @__PURE__ */ x.jsx("h3", { children: "No matching servers on loaded pages" }),
						y && /* @__PURE__ */ x.jsx("p", { children: "Load more to search additional servers." }),
						/* @__PURE__ */ x.jsx("button", {
							className: "button button-secondary",
							onClick: () => {
								u(""), m("all"), g(!1);
							},
							children: "Clear filters"
						})
					]
				}),
				ae.map((e) => {
					let t = Math.max(0, Math.floor((j - e.observed) / 1e3));
					return /* @__PURE__ */ x.jsxs("article", {
						className: "connect-row",
						children: [
							/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("h2", { children: e.name || e.app_id }), /* @__PURE__ */ x.jsx("span", {
								className: "mono",
								children: e.app_id
							})] }),
							/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx(nt, { status: tr(e) }), /* @__PURE__ */ x.jsxs("span", {
								className: "muted",
								children: [e.spark_version && `Spark ${e.spark_version} · `, e.age_seconds == null ? "Age unknown" : `Age ${ir(e.age_seconds + t)}`]
							})] }),
							/* @__PURE__ */ x.jsx(ar, {
								server: e,
								now: j
							}),
							/* @__PURE__ */ x.jsxs("button", {
								className: "button button-secondary button-small",
								disabled: E,
								onClick: () => T(e),
								"aria-label": `Inspect ${e.app_id}`,
								children: ["Inspect ", /* @__PURE__ */ x.jsx(M, { name: "arrow" })]
							})
						]
					}, e.driver_uid);
				})
			]
		}),
		E && /* @__PURE__ */ x.jsx("p", {
			role: "status",
			className: "empty-state",
			children: "Loading servers…"
		}),
		y && !E && /* @__PURE__ */ x.jsx("button", {
			className: "button button-secondary connect-more",
			onClick: () => void N(y),
			children: "Load more"
		}),
		w && /* @__PURE__ */ x.jsx(cr, {
			server: w,
			config: e,
			allowDelete: S,
			close: () => T(null),
			onDeleted: (e) => {
				T(null), A(e), N();
			}
		})
	] });
}
async function sr(e, t) {
	if (e.size > 65536) throw Error("Choose a receipt no larger than 64 KiB.");
	let n = await e.text(), r;
	try {
		r = JSON.parse(n);
	} catch {
		throw Error("Choose a JSON server receipt.");
	}
	let i = r?.server, a = i?.run;
	if (r?.schema_version !== 1 || !i || !a || Object.keys(r).length !== 2 || Object.keys(i).length !== 5 || Object.keys(a).length !== 4 || typeof i.service_uid != "string" || typeof i.driver_service_uid != "string" || i.service_name !== t.app_id + "-connect" || !Number.isInteger(i.port) || a.namespace !== t.namespace || a.app_id !== t.app_id || a.driver_pod !== t.driver_pod || a.driver_uid !== t.driver_uid) throw Error("Choose the original receipt for this driver and namespace.");
	return n;
}
function cr({ server: e, config: t, allowDelete: n, close: i, onDeleted: o }) {
	let [s, u] = r.useState(""), [f, m] = r.useState(null), h = r.useRef(null);
	r.useEffect(() => () => h.current?.abort(), []);
	let [g, _] = r.useState(!1), [v, y] = r.useState(""), [b, S] = r.useState(!1), [C, w] = r.useState(""), { namespace: T, app_id: E } = e, D = f?.observation, O = n && D && !D.missing.includes("driver"), ee = D && !D.missing.length && (D.status === "running" || D.status === "starting"), k = Tn + "/" + encodeURIComponent(T) + "/" + encodeURIComponent(E);
	async function A(n, r, i) {
		let o = AbortSignal.timeout(3e4);
		return (await p(await fetch(a(t.basePath, k + (r ? "" : "/status")), {
			method: r ? "DELETE" : "POST",
			credentials: "same-origin",
			redirect: "error",
			signal: i ? AbortSignal.any([i, o]) : o,
			headers: {
				"Content-Type": "application/json",
				...l(e.driver_uid),
				...r ? { "X-Spark-Confirm-Delete": E } : {}
			},
			body: n
		}))).json();
	}
	async function te(t) {
		if (g || !t && !s) return;
		let n = new AbortController();
		h.current = n, y(""), _(!0), S(!1), w(""), m(null), t && u("");
		try {
			let r = t ? await sr(t, e) : s;
			if (n.signal.aborted) return;
			u(r);
			let i = await A(r, !1, n.signal);
			if (n.signal.aborted) return;
			if (!Array.isArray(i?.missing) || ![
				"running",
				"starting",
				"deleting",
				"terminated",
				"unknown",
				"missing"
			].includes(i.status) || i.status === "missing" != !!i.missing.length || typeof i.endpoint != "string" || i.driver_reason != null && typeof i.driver_reason != "string" || i.missing.some((e) => ![
				"driver",
				"driver_service",
				"connect_service"
			].includes(e)) || i.activity != null && ![i.activity.active_sessions, i.activity.active_operations].every((e) => Number.isSafeInteger(e) && e >= 0)) throw Error("Invalid server status. Verify the receipt again.");
			m({
				fetchedAt: /* @__PURE__ */ new Date(),
				observation: i
			});
		} catch (e) {
			n.signal.aborted || y(d(e));
		} finally {
			h.current = null, n.signal.aborted || _(!1);
		}
	}
	async function ne() {
		if (O && s && b && C === E && !g) {
			_(!0);
			try {
				let e = await A(s, !0);
				if (e.status === "absent") o(`${E} is already absent.`);
				else if (e.status === "deletion_requested") o(`Deletion requested for ${E}. Kubernetes cleanup can take time.`);
				else throw Error("Unexpected response.");
			} catch (e) {
				y(`${d(e)} Deletion could be incomplete. Verify the receipt again before retrying.`), m(null), S(!1), w("");
			} finally {
				_(!1);
			}
		}
	}
	return /* @__PURE__ */ x.jsxs(N, {
		title: b ? "Delete Connect server?" : e.name || E,
		onClose: () => {
			g && b || i();
		},
		className: "connect-dialog",
		children: [
			/* @__PURE__ */ x.jsxs("dl", {
				className: "detail-grid",
				children: [
					/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Application ID" }), /* @__PURE__ */ x.jsx("dd", {
						className: "mono",
						children: E
					})] }),
					/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Namespace" }), /* @__PURE__ */ x.jsx("dd", { children: T })] }),
					/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Driver" }), /* @__PURE__ */ x.jsx("dd", { children: e.driver_pod })] }),
					/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Driver UID" }), /* @__PURE__ */ x.jsx("dd", {
						className: "mono",
						children: e.driver_uid
					})] }),
					!b && /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Image" }), /* @__PURE__ */ x.jsx("dd", { children: e.image || "Unknown" })] })
				]
			}),
			v && /* @__PURE__ */ x.jsx("p", {
				role: "alert",
				className: "notice notice-error",
				children: v
			}),
			!b && /* @__PURE__ */ x.jsxs("label", {
				className: "connect-input",
				children: [
					"Server receipt",
					/* @__PURE__ */ x.jsx("span", {
						className: "muted",
						children: "Choose the JSON file saved by connect server create. The API checks the recorded resource identities."
					}),
					/* @__PURE__ */ x.jsx("input", {
						type: "file",
						accept: ".json,application/json",
						disabled: g,
						onChange: (e) => {
							let t = e.target.files?.[0];
							e.target.value = "", t && te(t);
						}
					})
				]
			}),
			g && /* @__PURE__ */ x.jsx("p", {
				role: "status",
				children: b ? "Requesting deletion…" : "Verifying receipt…"
			}),
			s && /* @__PURE__ */ x.jsxs("div", {
				className: "connect-verification",
				children: [
					/* @__PURE__ */ x.jsxs("button", {
						className: "button button-secondary button-small",
						disabled: g,
						onClick: () => void te(),
						children: [/* @__PURE__ */ x.jsx(M, { name: "refresh" }), " Recheck receipt"]
					}),
					f && /* @__PURE__ */ x.jsx("span", {
						className: "muted",
						children: /* @__PURE__ */ x.jsx(j, {
							label: "Status",
							fetchedAt: f.fetchedAt
						})
					}),
					!b && ee && /* @__PURE__ */ x.jsxs("a", {
						className: "text-link",
						href: c(t, e),
						children: ["View this run ", /* @__PURE__ */ x.jsx(M, { name: "arrow" })]
					})
				]
			}),
			D && /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
				D.missing.length ? /* @__PURE__ */ x.jsxs("p", {
					className: "notice notice-warning",
					role: "status",
					children: ["Missing resources · ", D.missing.join(", ")]
				}) : /* @__PURE__ */ x.jsxs("p", {
					className: "notice notice-success",
					role: "status",
					children: ["Resource identities verified · ", D.status]
				}),
				/* @__PURE__ */ x.jsxs("dl", {
					className: "detail-grid",
					children: [
						/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Active sessions" }), /* @__PURE__ */ x.jsx("dd", { children: D.activity?.active_sessions ?? "Unknown" })] }),
						/* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Active operations" }), /* @__PURE__ */ x.jsx("dd", { children: D.activity?.active_operations ?? "Unknown" })] }),
						D.driver_reason && /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: "Driver reason" }), /* @__PURE__ */ x.jsx("dd", { children: D.driver_reason })] })
					]
				}),
				!b && D.missing.length === 0 && /* @__PURE__ */ x.jsxs("p", {
					className: "connect-endpoint",
					children: [
						"Private endpoint ",
						/* @__PURE__ */ x.jsx("code", { children: D.endpoint }),
						" · Query readiness unchecked"
					]
				}),
				O && (b ? /* @__PURE__ */ x.jsxs(x.Fragment, { children: [/* @__PURE__ */ x.jsxs("label", {
					className: "connect-input",
					children: [
						"Type ",
						E,
						" to confirm",
						/* @__PURE__ */ x.jsx("span", {
							className: "muted",
							children: "This stops the driver and removes its Services. Activity can change. Connected clients will lose their sessions."
						}),
						/* @__PURE__ */ x.jsx("input", {
							autoComplete: "off",
							spellCheck: !1,
							value: C,
							onChange: (e) => w(e.target.value),
							disabled: g
						})
					]
				}), /* @__PURE__ */ x.jsxs("div", {
					className: "dialog-actions",
					children: [/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						disabled: g,
						onClick: () => {
							S(!1), w("");
						},
						children: "Cancel"
					}), /* @__PURE__ */ x.jsx("button", {
						className: "button button-danger",
						disabled: g || C !== E,
						onClick: () => void ne(),
						children: "Confirm deletion"
					})]
				})] }) : /* @__PURE__ */ x.jsx("div", {
					className: "dialog-actions destructive-actions",
					children: /* @__PURE__ */ x.jsx("button", {
						className: "button button-danger-outline",
						onClick: () => S(!0),
						children: "Delete server"
					})
				}))
			] })
		]
	});
}
// node_modules/scheduler/cjs/scheduler.production.js
var lr = /* @__PURE__ */ e(((e) => {
	function t(e, t) {
		var n = e.length;
		for (e.push(t); 0 < n;) {
			var r = n - 1 >>> 1, a = e[r];
			if (0 < i(a, t)) e[r] = t, e[n] = a, n = r;
			else break;
		}
	}
	function n(e) {
		return e.length === 0 ? null : e[0];
	}
	function r(e) {
		if (e.length === 0) return null;
		var t = e[0], n = e.pop();
		if (n !== t) {
			e[0] = n;
			for (var r = 0, a = e.length, o = a >>> 1; r < o;) {
				var s = 2 * (r + 1) - 1, c = e[s], l = s + 1, u = e[l];
				if (0 > i(c, n)) l < a && 0 > i(u, c) ? (e[r] = u, e[l] = n, r = l) : (e[r] = c, e[s] = n, r = s);
				else if (l < a && 0 > i(u, n)) e[r] = u, e[l] = n, r = l;
				else break;
			}
		}
		return t;
	}
	function i(e, t) {
		var n = e.sortIndex - t.sortIndex;
		return n === 0 ? e.id - t.id : n;
	}
	if (e.unstable_now = void 0, typeof performance == "object" && typeof performance.now == "function") {
		var a = performance;
		e.unstable_now = function() {
			return a.now();
		};
	} else {
		var o = Date, s = o.now();
		e.unstable_now = function() {
			return o.now() - s;
		};
	}
	var c = [], l = [], u = 1, d = null, f = 3, p = !1, m = !1, h = !1, g = !1, _ = typeof setTimeout == "function" ? setTimeout : null, v = typeof clearTimeout == "function" ? clearTimeout : null, y = typeof setImmediate < "u" ? setImmediate : null;
	function b(e) {
		for (var i = n(l); i !== null;) {
			if (i.callback === null) r(l);
			else if (i.startTime <= e) r(l), i.sortIndex = i.expirationTime, t(c, i);
			else break;
			i = n(l);
		}
	}
	function x(e) {
		if (h = !1, b(e), !m) {
			if (n(c) !== null) m = !0, S || (S = !0, O());
			else {
				var t = n(l);
				t !== null && A(x, t.startTime - e);
			}
		}
	}
	var S = !1, C = -1, w = 5, T = -1;
	function E() {
		return g ? !0 : !(e.unstable_now() - T < w);
	}
	function D() {
		if (g = !1, S) {
			var t = e.unstable_now();
			T = t;
			var i = !0;
			try {
				e: {
					m = !1, h && (h = !1, v(C), C = -1), p = !0;
					var a = f;
					try {
						t: {
							for (b(t), d = n(c); d !== null && !(d.expirationTime > t && E());) {
								var o = d.callback;
								if (typeof o == "function") {
									d.callback = null, f = d.priorityLevel;
									var s = o(d.expirationTime <= t);
									if (t = e.unstable_now(), typeof s == "function") {
										d.callback = s, b(t), i = !0;
										break t;
									}
									d === n(c) && r(c), b(t);
								} else r(c);
								d = n(c);
							}
							if (d !== null) i = !0;
							else {
								var u = n(l);
								u !== null && A(x, u.startTime - t), i = !1;
							}
						}
						break e;
					} finally {
						d = null, f = a, p = !1;
					}
					i = void 0;
				}
			} finally {
				i ? O() : S = !1;
			}
		}
	}
	var O;
	if (typeof y == "function") O = function() {
		y(D);
	};
	else if (typeof MessageChannel < "u") {
		var ee = new MessageChannel(), k = ee.port2;
		ee.port1.onmessage = D, O = function() {
			k.postMessage(null);
		};
	} else O = function() {
		_(D, 0);
	};
	function A(t, n) {
		C = _(function() {
			t(e.unstable_now());
		}, n);
	}
	e.unstable_IdlePriority = 5, e.unstable_ImmediatePriority = 1, e.unstable_LowPriority = 4, e.unstable_NormalPriority = 3, e.unstable_Profiling = null, e.unstable_UserBlockingPriority = 2, e.unstable_cancelCallback = function(e) {
		e.callback = null;
	}, e.unstable_forceFrameRate = function(e) {
		0 > e || 125 < e ? console.error("forceFrameRate takes a positive int between 0 and 125, forcing frame rates higher than 125 fps is not supported") : w = 0 < e ? Math.floor(1e3 / e) : 5;
	}, e.unstable_getCurrentPriorityLevel = function() {
		return f;
	}, e.unstable_next = function(e) {
		switch (f) {
			case 1:
			case 2:
			case 3:
				var t = 3;
				break;
			default: t = f;
		}
		var n = f;
		f = t;
		try {
			return e();
		} finally {
			f = n;
		}
	}, e.unstable_requestPaint = function() {
		g = !0;
	}, e.unstable_runWithPriority = function(e, t) {
		switch (e) {
			case 1:
			case 2:
			case 3:
			case 4:
			case 5: break;
			default: e = 3;
		}
		var n = f;
		f = e;
		try {
			return t();
		} finally {
			f = n;
		}
	}, e.unstable_scheduleCallback = function(r, i, a) {
		var o = e.unstable_now();
		switch (typeof a == "object" && a ? (a = a.delay, a = typeof a == "number" && 0 < a ? o + a : o) : a = o, r) {
			case 1:
				var s = -1;
				break;
			case 2:
				s = 250;
				break;
			case 5:
				s = 0x3fffffff;
				break;
			case 4:
				s = 1e4;
				break;
			default: s = 5e3;
		}
		return s = a + s, r = {
			id: u++,
			callback: i,
			priorityLevel: r,
			startTime: a,
			expirationTime: s,
			sortIndex: -1
		}, a > o ? (r.sortIndex = a, t(l, r), n(c) === null && r === n(l) && (h ? (v(C), C = -1) : h = !0, A(x, a - o))) : (r.sortIndex = s, t(c, r), m || p || (m = !0, S || (S = !0, O()))), r;
	}, e.unstable_shouldYield = E, e.unstable_wrapCallback = function(e) {
		var t = f;
		return function() {
			var n = f;
			f = t;
			try {
				return e.apply(this, arguments);
			} finally {
				f = n;
			}
		};
	};
})), ur = /* @__PURE__ */ e(((e, t) => {
	t.exports = lr();
})), dr = /* @__PURE__ */ e(((e) => {
	var t = n();
	function r(e) {
		var t = "https://react.dev/errors/" + e;
		if (1 < arguments.length) {
			t += "?args[]=" + encodeURIComponent(arguments[1]);
			for (var n = 2; n < arguments.length; n++) t += "&args[]=" + encodeURIComponent(arguments[n]);
		}
		return "Minified React error #" + e + "; visit " + t + " for the full message or use the non-minified dev environment for full errors and additional helpful warnings.";
	}
	function i() {}
	var a = {
		d: {
			f: i,
			r: function() {
				throw Error(r(522));
			},
			D: i,
			C: i,
			L: i,
			m: i,
			X: i,
			S: i,
			M: i
		},
		p: 0,
		findDOMNode: null
	}, o = Symbol.for("react.portal"), s = Symbol.for("react.recoverable"), c = Symbol.for("react.optimistic_key"), l = t.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE;
	function u(e, t) {
		if (e === "font") return "";
		if (typeof t == "string") return t === "use-credentials" ? t : "";
	}
	e.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE = a, e.browser = function(e) {
		return {
			$$typeof: s,
			_reason: e
		};
	}, e.createPortal = function(e, t) {
		var n = 2 < arguments.length && arguments[2] !== void 0 ? arguments[2] : null;
		if (!t || t.nodeType !== 1 && t.nodeType !== 9 && t.nodeType !== 11) throw Error(r(299));
		return function(e, t, n) {
			var r = 3 < arguments.length && arguments[3] !== void 0 ? arguments[3] : null;
			return {
				$$typeof: o,
				key: r == null ? null : r === c ? c : "" + r,
				children: e,
				containerInfo: t,
				implementation: n
			};
		}(e, t, null, n);
	}, e.flushSync = function(e) {
		var t = l.T, n = a.p;
		try {
			if (l.T = null, a.p = 2, e) return e();
		} finally {
			l.T = t, a.p = n, a.d.f();
		}
	}, e.preconnect = function(e, t) {
		typeof e == "string" && (t ? (t = t.crossOrigin, t = typeof t == "string" ? t === "use-credentials" ? t : "" : void 0) : t = null, a.d.C(e, t));
	}, e.prefetchDNS = function(e) {
		typeof e == "string" && a.d.D(e);
	}, e.preinit = function(e, t) {
		if (typeof e == "string" && t && typeof t.as == "string") {
			var n = t.as, r = u(n, t.crossOrigin), i = typeof t.integrity == "string" ? t.integrity : void 0, o = typeof t.fetchPriority == "string" ? t.fetchPriority : void 0;
			n === "style" ? a.d.S(e, typeof t.precedence == "string" ? t.precedence : void 0, {
				crossOrigin: r,
				integrity: i,
				fetchPriority: o
			}) : n === "script" && a.d.X(e, {
				crossOrigin: r,
				integrity: i,
				fetchPriority: o,
				nonce: typeof t.nonce == "string" ? t.nonce : void 0
			});
		}
	}, e.preinitModule = function(e, t) {
		if (typeof e == "string") {
			if (typeof t == "object" && t) {
				if (t.as == null || t.as === "script") {
					var n = u(t.as, t.crossOrigin);
					a.d.M(e, {
						crossOrigin: n,
						integrity: typeof t.integrity == "string" ? t.integrity : void 0,
						nonce: typeof t.nonce == "string" ? t.nonce : void 0,
						fetchPriority: typeof t.fetchPriority == "string" ? t.fetchPriority : void 0
					});
				}
			} else t ?? a.d.M(e);
		}
	}, e.preload = function(e, t) {
		if (typeof e == "string" && typeof t == "object" && t && typeof t.as == "string") {
			var n = t.as, r = u(n, t.crossOrigin);
			a.d.L(e, n, {
				crossOrigin: r,
				integrity: typeof t.integrity == "string" ? t.integrity : void 0,
				nonce: typeof t.nonce == "string" ? t.nonce : void 0,
				type: typeof t.type == "string" ? t.type : void 0,
				fetchPriority: typeof t.fetchPriority == "string" ? t.fetchPriority : void 0,
				referrerPolicy: typeof t.referrerPolicy == "string" ? t.referrerPolicy : void 0,
				imageSrcSet: typeof t.imageSrcSet == "string" ? t.imageSrcSet : void 0,
				imageSizes: typeof t.imageSizes == "string" ? t.imageSizes : void 0,
				media: typeof t.media == "string" ? t.media : void 0
			});
		}
	}, e.preloadModule = function(e, t) {
		if (typeof e == "string") {
			if (t) {
				var n = u(t.as, t.crossOrigin);
				a.d.m(e, {
					as: typeof t.as == "string" && t.as !== "script" ? t.as : void 0,
					crossOrigin: n,
					integrity: typeof t.integrity == "string" ? t.integrity : void 0,
					nonce: typeof t.nonce == "string" ? t.nonce : void 0,
					fetchPriority: typeof t.fetchPriority == "string" ? t.fetchPriority : void 0
				});
			} else a.d.m(e);
		}
	}, e.requestFormReset = function(e) {
		a.d.r(e);
	}, e.unstable_batchedUpdates = function(e, t) {
		return e(t);
	}, e.useFormState = function(e, t, n) {
		return l.H.useFormState(e, t, n);
	}, e.useFormStatus = function() {
		return l.H.useHostTransitionStatus();
	}, e.version = "19.3.1";
})), fr = /* @__PURE__ */ e(((e, t) => {
	function n() {
		if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u" && typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE == "function") try {
			__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(n);
		} catch (e) {
			console.error(e);
		}
	}
	n(), t.exports = dr();
})), pr = /* @__PURE__ */ e(((e) => {
	var t = ur(), r = n(), i = fr();
	function a(e) {
		var t = "https://react.dev/errors/" + e;
		if (1 < arguments.length) {
			t += "?args[]=" + encodeURIComponent(arguments[1]);
			for (var n = 2; n < arguments.length; n++) t += "&args[]=" + encodeURIComponent(arguments[n]);
		}
		return "Minified React error #" + e + "; visit " + t + " for the full message or use the non-minified dev environment for full errors and additional helpful warnings.";
	}
	function o(e) {
		for (var t = e, n = t; n && !n.alternate;) (t = n).flags & 4098 && (e = t.return), n = t.return;
		for (; t.return;) t = t.return;
		return t.tag === 3 ? e : null;
	}
	function s(e) {
		if (e.tag === 13) {
			var t = e.memoizedState;
			if (t === null && (e = e.alternate) !== null && (t = e.memoizedState), t !== null) return t.dehydrated;
		}
		return null;
	}
	function c(e) {
		if (e.tag === 31) {
			var t = e.memoizedState;
			if (t === null && (e = e.alternate) !== null && (t = e.memoizedState), t !== null) return t.dehydrated;
		}
		return null;
	}
	function l(e) {
		if (o(e) !== e) throw Error(a(188));
	}
	function u(e) {
		var t = e.alternate;
		if (!t) {
			if ((t = o(e)) === null) throw Error(a(188));
			return t === e ? e : null;
		}
		for (var n = e, r = t;;) {
			var i = n.return;
			if (i === null) break;
			var s = i.alternate;
			if (s === null) {
				if ((r = i.return) !== null) {
					n = r;
					continue;
				}
				break;
			}
			if (i.child === s.child) {
				for (s = i.child; s;) {
					if (s === n) return l(i), e;
					if (s === r) return l(i), t;
					s = s.sibling;
				}
				throw Error(a(188));
			}
			if (n.return !== r.return) n = i, r = s;
			else {
				for (var c = !1, u = i.child; u;) {
					if (u === n) {
						c = !0, n = i, r = s;
						break;
					}
					if (u === r) {
						c = !0, r = i, n = s;
						break;
					}
					u = u.sibling;
				}
				if (!c) {
					for (u = s.child; u;) {
						if (u === n) {
							c = !0, n = s, r = i;
							break;
						}
						if (u === r) {
							c = !0, r = s, n = i;
							break;
						}
						u = u.sibling;
					}
					if (!c) throw Error(a(189));
				}
			}
			if (n.alternate !== r) throw Error(a(190));
		}
		if (n.tag !== 3) throw Error(a(188));
		return n.stateNode.current === n ? e : t;
	}
	function d(e) {
		var t = e.tag;
		if (t === 5 || t === 26 || t === 27 || t === 6) return e;
		for (e = e.child; e !== null;) {
			if ((t = d(e)) !== null) return t;
			e = e.sibling;
		}
		return null;
	}
	function f(e, t, n, r, i, a) {
		for (; e !== null;) {
			if ((e.tag === 5 || e.tag === 27 || e.tag === 6) && n(e, r, i, a) || (e.tag !== 22 || e.memoizedState === null) && (t || e.tag !== 5 && e.tag !== 27) && f(e.child, t, n, r, i, a)) return !0;
			e = e.sibling;
		}
		return !1;
	}
	function p(e) {
		for (e = e.return; e !== null;) {
			if (e.tag === 3 || e.tag === 5 || e.tag === 27) return e;
			e = e.return;
		}
		return null;
	}
	function m(e) {
		var t = !1;
		for (e = e.return; e !== null && (e.tag === 4 && (t = !0), e.tag !== 3 && e.tag !== 5 && e.tag !== 27);) e = e.return;
		return t;
	}
	function h(e) {
		var t = [null, null], n = p(e);
		return n === null || g(t, e, n.child, { foundSelf: !1 }), t;
	}
	function g(e, t, n, r) {
		for (; n !== null;) {
			if (n === t) r.foundSelf = !0;
			else if (n.tag === 5 || n.tag === 27 || n.tag === 6) {
				if (r.foundSelf) return e[1] = n, !0;
				e[0] = n;
			} else if ((n.tag !== 22 || n.memoizedState === null) && g(e, t, n.child, r)) return !0;
			n = n.sibling;
		}
		return !1;
	}
	function _(e) {
		switch (e.tag) {
			case 5:
			case 27:
			case 6: return e.stateNode;
			case 3: return e.stateNode.containerInfo;
			default: throw Error(a(559));
		}
	}
	var v = null, y = null;
	function b(e, t, n) {
		return e === n || e === t && (v = e, !0);
	}
	function x(e, t, n) {
		return e === n ? (y = e, !1) : e === t && (y !== null && (v = e), !0);
	}
	function S(e) {
		if (e === null) return null;
		do
			e = e === null ? null : e.return;
		while (e && e.tag !== 5 && e.tag !== 27 && e.tag !== 3);
		return e || null;
	}
	function C(e, t, n) {
		for (var r = 0, i = e; i; i = n(i)) r++;
		i = 0;
		for (var a = t; a; a = n(a)) i++;
		for (; 0 < r - i;) e = n(e), r--;
		for (; 0 < i - r;) t = n(t), i--;
		for (; r--;) {
			if (e === t || t !== null && e === t.alternate) return e;
			e = n(e), t = n(t);
		}
		return null;
	}
	var w = Object.assign, T = Symbol.for("react.element"), E = Symbol.for("react.transitional.element"), D = Symbol.for("react.portal"), O = Symbol.for("react.fragment"), ee = Symbol.for("react.strict_mode"), k = Symbol.for("react.profiler"), A = Symbol.for("react.consumer"), j = Symbol.for("react.context"), te = Symbol.for("react.forward_ref"), M = Symbol.for("react.suspense"), ne = Symbol.for("react.suspense_list"), N = Symbol.for("react.memo"), P = Symbol.for("react.lazy"), re = Symbol.for("react.activity"), ie = Symbol.for("react.legacy_hidden"), ae = Symbol.for("react.memo_cache_sentinel"), oe = Symbol.for("react.view_transition"), se = Symbol.for("react.recoverable"), ce = Symbol.iterator;
	function le(e) {
		return typeof e != "object" || !e ? null : typeof (e = ce && e[ce] || e["@@iterator"]) == "function" ? e : null;
	}
	var ue = Symbol.for("react.client.reference");
	function de(e) {
		if (e == null) return null;
		if (typeof e == "function") return e.$$typeof === ue ? null : e.displayName || e.name || null;
		if (typeof e == "string") return e;
		switch (e) {
			case O: return "Fragment";
			case k: return "Profiler";
			case ee: return "StrictMode";
			case M: return "Suspense";
			case ne: return "SuspenseList";
			case re: return "Activity";
			case oe: return "ViewTransition";
		}
		if (typeof e == "object") switch (e.$$typeof) {
			case D: return "Portal";
			case j: return e.displayName || "Context";
			case A: return (e._context.displayName || "Context") + ".Consumer";
			case te:
				var t = e.render;
				return e = e.displayName, e ||= (e = t.displayName || t.name || "") === "" ? "ForwardRef" : "ForwardRef(" + e + ")";
			case N: return (t = e.displayName || null) === null ? de(e.type) || "Memo" : t;
			case P:
				t = e._payload, e = e._init;
				try {
					return de(e(t));
				} catch {}
		}
		return null;
	}
	var fe = Array.isArray, F = r.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE, I = i.__DOM_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE, pe = {
		pending: !1,
		data: null,
		method: null,
		action: null
	}, me = [], he = -1;
	function ge(e) {
		return { current: e };
	}
	function _e(e) {
		0 > he || (e.current = me[he], me[he] = null, he--);
	}
	function L(e, t) {
		he++, me[he] = e.current, e.current = t;
	}
	var ve = ge(null), ye = ge(null), be = ge(null), xe = ge(null);
	function Se(e, t) {
		switch (L(be, t), L(ye, e), L(ve, null), t.nodeType) {
			case 9:
			case 11:
				e = (e = t.documentElement) && (e = e.namespaceURI) ? ib(e) : 0;
				break;
			default: if (e = t.tagName, t = t.namespaceURI) t = ib(t), e = ab(t, e);
			else switch (e) {
				case "svg":
					e = 1;
					break;
				case "math":
					e = 2;
					break;
				default: e = 0;
			}
		}
		_e(ve), L(ve, e);
	}
	function Ce() {
		_e(ve), _e(ye), _e(be);
	}
	function we(e) {
		var t = e.memoizedState;
		t !== null && (_5._currentValue = t.memoizedState, L(xe, e)), t = ve.current;
		var n = ab(t, e.type);
		t !== n && (L(ye, e), L(ve, n));
	}
	function Te(e) {
		ye.current === e && (_e(ve), _e(ye)), xe.current === e && (_e(xe), _5._currentValue = pe);
	}
	var Ee, et;
	function tt(e) {
		if (Ee === void 0) try {
			throw Error();
		} catch (e) {
			var t = e.stack.trim().match(/\n( *(at )?)/);
			Ee = t && t[1] || "", et = -1 < e.stack.indexOf("\n    at") ? " (<anonymous>)" : -1 < e.stack.indexOf("@") ? "@unknown:0:0" : "";
		}
		return "\n" + Ee + e + et;
	}
	var nt = !1;
	function rt(e, t) {
		if (!e || nt) return "";
		nt = !0;
		var n = Error.prepareStackTrace;
		Error.prepareStackTrace = void 0;
		try {
			var r = { DetermineComponentFrameRoot: function() {
				try {
					if (t) {
						var n = function() {
							throw Error();
						};
						if (Object.defineProperty(n.prototype, "props", { set: function() {
							throw Error();
						} }), typeof Reflect == "object" && Reflect.construct) {
							try {
								Reflect.construct(n, []);
							} catch (e) {
								var r = e;
							}
							Reflect.construct(e, [], n);
						} else {
							try {
								n.call();
							} catch (e) {
								r = e;
							}
							n = !1;
							try {
								var i = Object.getOwnPropertyDescriptor(e.prototype, "props");
								Object.defineProperty(e.prototype, "props", {
									configurable: !0,
									set: function() {
										throw Error();
									}
								}), n = !0, new e();
							} finally {
								n && (i === void 0 ? delete e.prototype.props : Object.defineProperty(e.prototype, "props", i));
							}
						}
					} else {
						try {
							throw Error();
						} catch (e) {
							r = e;
						}
						(n = e()) && typeof n.catch == "function" && n.catch(function() {});
					}
				} catch (e) {
					if (e && r && typeof e.stack == "string") return [e.stack, r.stack];
				}
				return [null, null];
			} };
			r.DetermineComponentFrameRoot.displayName = "DetermineComponentFrameRoot";
			var i = Object.getOwnPropertyDescriptor(r.DetermineComponentFrameRoot, "name");
			i && i.configurable && Object.defineProperty(r.DetermineComponentFrameRoot, "name", { value: "DetermineComponentFrameRoot" });
			var a = r.DetermineComponentFrameRoot(), o = a[0], s = a[1];
			if (o && s) {
				var c = o.split("\n"), l = s.split("\n");
				for (i = r = 0; r < c.length && !c[r].includes("DetermineComponentFrameRoot");) r++;
				for (; i < l.length && !l[i].includes("DetermineComponentFrameRoot");) i++;
				if (r === c.length || i === l.length) for (r = c.length - 1, i = l.length - 1; 1 <= r && 0 <= i && c[r] !== l[i];) i--;
				for (; 1 <= r && 0 <= i; r--, i--) if (c[r] !== l[i]) {
					if (r !== 1 || i !== 1) do
						if (r--, i--, 0 > i || c[r] !== l[i]) {
							var u = "\n" + c[r].replace(" at new ", " at ");
							return e.displayName && u.includes("<anonymous>") && (u = u.replace("<anonymous>", e.displayName)), u;
						}
					while (1 <= r && 0 <= i);
					break;
				}
			}
		} finally {
			nt = !1, Error.prepareStackTrace = n;
		}
		return (n = e ? e.displayName || e.name : "") ? tt(n) : "";
	}
	function it(e, t) {
		switch (e.tag) {
			case 26:
			case 27:
			case 5: return tt(e.type);
			case 16: return tt("Lazy");
			case 13: return e.child !== t && t !== null ? tt("Suspense Fallback") : tt("Suspense");
			case 19: return tt("SuspenseList");
			case 0:
			case 15: return rt(e.type, !1);
			case 11: return rt(e.type.render, !1);
			case 1: return rt(e.type, !0);
			case 31: return tt("Activity");
			case 30: return tt("ViewTransition");
			default: return "";
		}
	}
	function at(e) {
		try {
			var t = "", n = null;
			do
				t += it(e, n), n = e, e = e.return;
			while (e);
			return t;
		} catch (e) {
			return "\nError generating stack: " + e.message + "\n" + e.stack;
		}
	}
	var ot = Object.prototype.hasOwnProperty, st = t.unstable_scheduleCallback, ct = t.unstable_cancelCallback, lt = t.unstable_shouldYield, R = t.unstable_requestPaint, ut = t.unstable_now, dt = t.unstable_getCurrentPriorityLevel, ft = t.unstable_ImmediatePriority, pt = t.unstable_UserBlockingPriority, mt = t.unstable_NormalPriority, ht = t.unstable_LowPriority, gt = t.unstable_IdlePriority, _t = t.log, vt = t.unstable_setDisableYieldValue, yt = null, bt = null;
	function xt(e) {
		if (typeof _t == "function" && vt(e), bt && typeof bt.setStrictMode == "function") try {
			bt.setStrictMode(yt, e);
		} catch {}
	}
	var St = Math.clz32 ? Math.clz32 : function(e) {
		return (e >>>= 0) == 0 ? 32 : 31 - (Ct(e) / wt | 0) | 0;
	}, Ct = Math.log, wt = Math.LN2, Tt = 256, Et = 262144, en = 4194304;
	function tn(e) {
		var t = e & 42;
		if (t !== 0) return t;
		switch (e & -e) {
			case 1: return 1;
			case 2: return 2;
			case 4: return 4;
			case 8: return 8;
			case 16: return 16;
			case 32: return 32;
			case 64: return 64;
			case 128: return 128;
			case 256:
			case 512:
			case 1024:
			case 2048:
			case 4096:
			case 8192:
			case 16384:
			case 32768:
			case 65536:
			case 131072: return e & -e;
			case 262144:
			case 524288:
			case 1048576:
			case 2097152: return e & 3932160;
			case 4194304:
			case 8388608:
			case 16777216:
			case 33554432: return e & 62914560;
			case 67108864: return 67108864;
			case 0x8000000: return 0x8000000;
			case 268435456: return 268435456;
			case 536870912: return 536870912;
			case 0x40000000: return 0;
			default: return e;
		}
	}
	function z(e, t, n) {
		var r = e.pendingLanes;
		if (r === 0) return 0;
		var i = 0, a = e.suspendedLanes, o = e.pingedLanes;
		e = e.warmLanes;
		var s = r & 0x7ffffff;
		return s === 0 ? (s = r & ~a) === 0 ? o === 0 ? n || (n = r & ~e) !== 0 && (i = tn(n)) : i = tn(o) : i = tn(s) : (r = s & ~a) === 0 ? (o &= s) === 0 ? n || (n = s & ~e) !== 0 && (i = tn(n)) : i = tn(o) : i = tn(r), i === 0 ? 0 : t !== 0 && t !== i && (t & a) === 0 && (a = i & -i, n = t & -t, a >= n || a === 32 && n & 4194048) ? t : i;
	}
	function nn(e, t) {
		return (e.pendingLanes & ~(e.suspendedLanes & ~e.pingedLanes) & t) === 0;
	}
	function rn(e, t) {
		t & 8 && (t |= t & 32);
		var n = e.entangledLanes;
		if (n !== 0) for (e = e.entanglements, n &= t; 0 < n;) {
			var r = 31 - St(n), i = 1 << r;
			t |= e[r], n &= ~i;
		}
		return t;
	}
	function an(e, t) {
		switch (e) {
			case 1:
			case 2:
			case 4:
			case 8:
			case 64: return t + 250;
			case 16:
			case 32:
			case 128:
			case 256:
			case 512:
			case 1024:
			case 2048:
			case 4096:
			case 8192:
			case 16384:
			case 32768:
			case 65536:
			case 131072:
			case 262144:
			case 524288:
			case 1048576:
			case 2097152: return t + 5e3;
			default: return -1;
		}
	}
	function on() {
		var e = en;
		return !((en <<= 1) & 62914560) && (en = 4194304), e;
	}
	function sn(e) {
		for (var t = [], n = 0; 31 > n; n++) t.push(e);
		return t;
	}
	function cn(e, t) {
		e.pendingLanes |= t, t !== 268435456 && (e.suspendedLanes = 0, e.pingedLanes = 0, e.warmLanes = 0);
	}
	function ln(e, t, n, r, i, a) {
		var o = e.pendingLanes;
		e.pendingLanes = n, e.suspendedLanes = 0, e.pingedLanes = 0, e.warmLanes = 0, e.expiredLanes &= n, e.entangledLanes &= n, e.errorRecoveryDisabledLanes &= n, e.shellSuspendCounter = 0;
		var s = e.entanglements, c = e.expirationTimes, l = e.hiddenUpdates;
		for (n = o & ~n; 0 < n;) {
			var u = 31 - St(n), d = 1 << u;
			s[u] = 0, c[u] = -1;
			var f = l[u];
			if (f !== null) for (l[u] = null, u = 0; u < f.length; u++) {
				var p = f[u];
				p !== null && (p.lane &= -536870913);
			}
			n &= ~d;
		}
		r !== 0 && un(e, r, 0), a !== 0 && i === 0 && e.tag !== 0 && (e.suspendedLanes |= a & ~(o & ~t));
	}
	function un(e, t, n) {
		e.pendingLanes |= t, e.suspendedLanes &= ~t;
		var r = 31 - St(t);
		e.entangledLanes |= t, e.entanglements[r] = e.entanglements[r] | 0x40000000 | n & 261930;
	}
	function dn(e, t) {
		var n = e.entangledLanes |= t;
		for (e = e.entanglements; n;) {
			var r = 31 - St(n), i = 1 << r;
			i & t | e[r] & t && (e[r] |= t), n &= ~i;
		}
	}
	function fn(e, t) {
		var n = t & -t;
		return ((n = n & 42 ? 1 : pn(n)) & (e.suspendedLanes | t)) === 0 ? n : 0;
	}
	function pn(e) {
		switch (e) {
			case 2:
				e = 1;
				break;
			case 8:
				e = 4;
				break;
			case 32:
				e = 16;
				break;
			case 256:
			case 512:
			case 1024:
			case 2048:
			case 4096:
			case 8192:
			case 16384:
			case 32768:
			case 65536:
			case 131072:
			case 262144:
			case 524288:
			case 1048576:
			case 2097152:
			case 4194304:
			case 8388608:
			case 16777216:
			case 33554432:
				e = 128;
				break;
			case 268435456:
				e = 0x8000000;
				break;
			default: e = 0;
		}
		return e;
	}
	function mn(e) {
		return e &= -e, 2 < e ? 8 < e ? e & 0x7ffffff ? 32 : 268435456 : 8 : 2;
	}
	function hn() {
		var e = I.p;
		return e === 0 ? (e = window.event) === void 0 ? 32 : a7(e.type) : e;
	}
	function gn(e, t) {
		var n = I.p;
		try {
			return I.p = e, t();
		} finally {
			I.p = n;
		}
	}
	var _n = Math.random().toString(36).slice(2), vn = "__reactFiber$" + _n, yn = "__reactProps$" + _n, bn = "__reactContainer$" + _n, xn = "__reactEvents$" + _n, Sn = "__reactListeners$" + _n, Cn = "__reactHandles$" + _n, wn = "__reactResources$" + _n, Tn = "__reactMarker$" + _n, En = "__reactLoad$" + _n;
	function er(e) {
		delete e[vn], delete e[yn], delete e[Sn], delete e[Cn];
	}
	function tr(e) {
		var t;
		if (t = e[vn]) return t;
		for (var n = e.parentNode; n;) {
			if (t = n[bn] || n[vn]) {
				if (n = t.alternate, t.child !== null || n !== null && n.child !== null) for (e = ax(e); e !== null;) {
					if (n = e[vn]) return n;
					e = ax(e);
				}
				return t;
			}
			e = n, n = e.parentNode;
		}
		return null;
	}
	function nr(e) {
		if (e = e[vn] || e[bn]) {
			var t = e.tag;
			if (t === 5 || t === 6 || t === 13 || t === 31 || t === 26 || t === 27 || t === 3) return e;
		}
		return null;
	}
	function rr(e) {
		var t = e.tag;
		if (t === 5 || t === 26 || t === 27 || t === 6) return e.stateNode;
		throw Error(a(33));
	}
	function ir(e) {
		var t = e[wn];
		return t ||= e[wn] = {
			hoistableStyles: /* @__PURE__ */ new Map(),
			hoistableScripts: /* @__PURE__ */ new Map()
		};
	}
	function ar(e) {
		e[Tn] = !0;
	}
	function or(e) {
		e[En] = void 0;
	}
	var sr = /* @__PURE__ */ new Set(), cr = {};
	function lr(e, t) {
		dr(e, t), dr(e + "Capture", t);
	}
	function dr(e, t) {
		for (cr[e] = t, e = 0; e < t.length; e++) sr.add(t[e]);
	}
	var pr = RegExp("^[:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD][:A-Z_a-z\\u00C0-\\u00D6\\u00D8-\\u00F6\\u00F8-\\u02FF\\u0370-\\u037D\\u037F-\\u1FFF\\u200C-\\u200D\\u2070-\\u218F\\u2C00-\\u2FEF\\u3001-\\uD7FF\\uF900-\\uFDCF\\uFDF0-\\uFFFD\\-.0-9\\u00B7\\u0300-\\u036F\\u203F-\\u2040]*$"), mr = {}, hr = {};
	function gr(e) {
		return ot.call(hr, e) ? !0 : ot.call(mr, e) ? !1 : pr.test(e) ? hr[e] = !0 : (mr[e] = !0, !1);
	}
	var B = !1;
	function _r() {
		var e = B;
		return B = !1, e;
	}
	function vr(e, t, n) {
		if (gr(t)) {
			if (n === null) e.removeAttribute(t);
			else {
				switch (typeof n) {
					case "undefined":
					case "function":
					case "symbol":
						e.removeAttribute(t);
						return;
					case "boolean":
						var r = t.toLowerCase().slice(0, 5);
						if (r !== "data-" && r !== "aria-") {
							e.removeAttribute(t);
							return;
						}
				}
				e.setAttribute(t, n);
			}
		}
	}
	function yr(e, t, n) {
		if (n === null) e.removeAttribute(t);
		else {
			switch (typeof n) {
				case "undefined":
				case "function":
				case "symbol":
				case "boolean":
					e.removeAttribute(t);
					return;
			}
			e.setAttribute(t, n);
		}
	}
	function br(e, t, n, r) {
		if (r === null) e.removeAttribute(n);
		else {
			switch (typeof r) {
				case "undefined":
				case "function":
				case "symbol":
				case "boolean":
					e.removeAttribute(n);
					return;
			}
			e.setAttributeNS(t, n, r);
		}
	}
	function xr(e) {
		switch (typeof e) {
			case "bigint":
			case "boolean":
			case "number":
			case "string":
			case "undefined":
			case "object": return e;
			default: return "";
		}
	}
	function Sr(e) {
		var t = e.type;
		return (e = e.nodeName) && e.toLowerCase() === "input" && (t === "checkbox" || t === "radio");
	}
	function Cr(e, t, n) {
		var r = Object.getOwnPropertyDescriptor(e.constructor.prototype, t);
		if (!e.hasOwnProperty(t) && r !== void 0 && typeof r.get == "function" && typeof r.set == "function") {
			var i = r.get, a = r.set;
			return Object.defineProperty(e, t, {
				configurable: !0,
				get: function() {
					return i.call(this);
				},
				set: function(e) {
					n = "" + e, a.call(this, e);
				}
			}), Object.defineProperty(e, t, { enumerable: r.enumerable }), {
				getValue: function() {
					return n;
				},
				setValue: function(e) {
					n = "" + e;
				},
				stopTracking: function() {
					e._valueTracker = null, delete e[t];
				}
			};
		}
	}
	function wr(e) {
		if (!e._valueTracker) {
			var t = Sr(e) ? "checked" : "value";
			e._valueTracker = Cr(e, t, "" + e[t]);
		}
	}
	function Tr(e) {
		if (!e) return !1;
		var t = e._valueTracker;
		if (!t) return !0;
		var n = t.getValue(), r = "";
		return e && (r = Sr(e) ? e.checked ? "true" : "false" : e.value), (e = r) !== n && (t.setValue(e), !0);
	}
	var Er = /[\n"\\]/g;
	function ei(e) {
		return e.replace(Er, function(e) {
			return "\\" + e.charCodeAt(0).toString(16) + " ";
		});
	}
	function ti(e, t, n, r, i, a, o, s) {
		e.name = "", o != null && typeof o != "function" && typeof o != "symbol" && typeof o != "boolean" ? e.type = o : e.removeAttribute("type"), t == null ? o !== "submit" && o !== "reset" || e.removeAttribute("value") : o === "number" ? (t === 0 && e.value === "" || e.value != t) && (e.value = "" + xr(t)) : e.value !== "" + xr(t) && (e.value = "" + xr(t)), t == null ? n == null ? r != null && e.removeAttribute("value") : ri(e, xr(n)) : o === "number" && e.value == t ? ri(e, xr(e.value)) : ri(e, xr(t)), i == null && a != null && (e.defaultChecked = !!a), i != null && (e.checked = i && typeof i != "function" && typeof i != "symbol"), s != null && typeof s != "function" && typeof s != "symbol" && typeof s != "boolean" ? e.name = "" + xr(s) : e.removeAttribute("name");
	}
	function ni(e, t, n, r, i, a, o, s) {
		if (a != null && typeof a != "function" && typeof a != "symbol" && typeof a != "boolean" && (e.type = a), t != null || n != null) {
			if (!(a !== "submit" && a !== "reset" || t != null)) {
				wr(e);
				return;
			}
			n = n == null ? "" : "" + xr(n), t = t == null ? n : "" + xr(t), s || t === e.value || (e.value = t), e.defaultValue = t;
		}
		r ??= i, r = typeof r != "function" && typeof r != "symbol" && !!r, e.checked = s ? e.checked : !!r, e.defaultChecked = !!r, o != null && typeof o != "function" && typeof o != "symbol" && typeof o != "boolean" && (e.name = o), wr(e);
	}
	function ri(e, t) {
		e.defaultValue !== "" + t && (e.defaultValue = "" + t);
	}
	function ii(e, t, n, r) {
		if (e = e.options, t) {
			t = {};
			for (var i = 0; i < n.length; i++) t["$" + n[i]] = !0;
			for (n = 0; n < e.length; n++) i = t.hasOwnProperty("$" + e[n].value), e[n].selected !== i && (e[n].selected = i), i && r && (e[n].defaultSelected = !0);
		} else {
			for (n = "" + xr(n), t = null, i = 0; i < e.length; i++) {
				if (e[i].value === n) {
					e[i].selected = !0, r && (e[i].defaultSelected = !0);
					return;
				}
				t !== null || e[i].disabled || (t = e[i]);
			}
			t !== null && (t.selected = !0);
		}
	}
	function ai(e, t, n) {
		t != null && ((t = "" + xr(t)) !== e.value && (e.value = t), n == null) ? e.defaultValue !== t && (e.defaultValue = t) : e.defaultValue = n == null ? "" : "" + xr(n);
	}
	function oi(e, t, n, r) {
		if (t == null) {
			if (r != null) {
				if (n != null) throw Error(a(92));
				if (fe(r)) {
					if (1 < r.length) throw Error(a(93));
					r = r[0];
				}
				n = r;
			}
			t = n ??= "";
		}
		n = xr(t), e.defaultValue = n, (r = e.textContent) === n && r !== "" && r !== null && (e.value = r), wr(e);
	}
	function si(e, t) {
		if (t) {
			var n = e.firstChild;
			if (n && n === e.lastChild && n.nodeType === 3) {
				n.nodeValue = t;
				return;
			}
		}
		e.textContent = t;
	}
	var ci = new Set("animationIterationCount aspectRatio borderImageOutset borderImageSlice borderImageWidth boxFlex boxFlexGroup boxOrdinalGroup columnCount columns flex flexGrow flexPositive flexShrink flexNegative flexOrder gridArea gridRow gridRowEnd gridRowSpan gridRowStart gridColumn gridColumnEnd gridColumnSpan gridColumnStart fontWeight lineClamp lineHeight opacity order orphans scale tabSize widows zIndex zoom fillOpacity floodOpacity stopOpacity strokeDasharray strokeDashoffset strokeMiterlimit strokeOpacity strokeWidth MozAnimationIterationCount MozBoxFlex MozBoxFlexGroup MozLineClamp msAnimationIterationCount msFlex msZoom msFlexGrow msFlexNegative msFlexOrder msFlexPositive msFlexShrink msGridColumn msGridColumnSpan msGridRow msGridRowSpan WebkitAnimationIterationCount WebkitBoxFlex WebKitBoxFlexGroup WebkitBoxOrdinalGroup WebkitColumnCount WebkitColumns WebkitFlex WebkitFlexGrow WebkitFlexPositive WebkitFlexShrink WebkitLineClamp".split(" "));
	function li(e, t, n) {
		var r = t.indexOf("--") === 0;
		n == null || typeof n == "boolean" || n === "" ? r ? e.setProperty(t, "") : t === "float" ? e.cssFloat = "" : e[t] = "" : r ? e.setProperty(t, n) : typeof n != "number" || n === 0 || ci.has(t) ? t === "float" ? e.cssFloat = n : e[t] = ("" + n).trim() : e[t] = n + "px";
	}
	function ui(e, t, n) {
		if (t != null && typeof t != "object") throw Error(a(62));
		if (e = e.style, n != null) {
			for (var r in n) !n.hasOwnProperty(r) || t != null && t.hasOwnProperty(r) || (r.indexOf("--") === 0 ? e.setProperty(r, "") : r === "float" ? e.cssFloat = "" : e[r] = "", B = !0);
			for (var i in t) r = t[i], t.hasOwnProperty(i) && n[i] !== r && (li(e, i, r), B = !0);
		} else for (var o in t) t.hasOwnProperty(o) && li(e, o, t[o]);
	}
	function di(e) {
		if (e.indexOf("-") === -1) return !1;
		switch (e) {
			case "annotation-xml":
			case "color-profile":
			case "font-face":
			case "font-face-src":
			case "font-face-uri":
			case "font-face-format":
			case "font-face-name":
			case "missing-glyph": return !1;
			default: return !0;
		}
	}
	var fi = /* @__PURE__ */ new Map([
		["acceptCharset", "accept-charset"],
		["htmlFor", "for"],
		["httpEquiv", "http-equiv"],
		["crossOrigin", "crossorigin"],
		["accentHeight", "accent-height"],
		["alignmentBaseline", "alignment-baseline"],
		["arabicForm", "arabic-form"],
		["baselineShift", "baseline-shift"],
		["capHeight", "cap-height"],
		["clipPath", "clip-path"],
		["clipRule", "clip-rule"],
		["colorInterpolation", "color-interpolation"],
		["colorInterpolationFilters", "color-interpolation-filters"],
		["colorProfile", "color-profile"],
		["colorRendering", "color-rendering"],
		["dominantBaseline", "dominant-baseline"],
		["enableBackground", "enable-background"],
		["fillOpacity", "fill-opacity"],
		["fillRule", "fill-rule"],
		["floodColor", "flood-color"],
		["floodOpacity", "flood-opacity"],
		["fontFamily", "font-family"],
		["fontSize", "font-size"],
		["fontSizeAdjust", "font-size-adjust"],
		["fontStretch", "font-stretch"],
		["fontStyle", "font-style"],
		["fontVariant", "font-variant"],
		["fontWeight", "font-weight"],
		["glyphName", "glyph-name"],
		["glyphOrientationHorizontal", "glyph-orientation-horizontal"],
		["glyphOrientationVertical", "glyph-orientation-vertical"],
		["horizAdvX", "horiz-adv-x"],
		["horizOriginX", "horiz-origin-x"],
		["imageRendering", "image-rendering"],
		["letterSpacing", "letter-spacing"],
		["lightingColor", "lighting-color"],
		["markerEnd", "marker-end"],
		["markerMid", "marker-mid"],
		["markerStart", "marker-start"],
		["maskType", "mask-type"],
		["overlinePosition", "overline-position"],
		["overlineThickness", "overline-thickness"],
		["paintOrder", "paint-order"],
		["panose-1", "panose-1"],
		["pointerEvents", "pointer-events"],
		["renderingIntent", "rendering-intent"],
		["shapeRendering", "shape-rendering"],
		["stopColor", "stop-color"],
		["stopOpacity", "stop-opacity"],
		["strikethroughPosition", "strikethrough-position"],
		["strikethroughThickness", "strikethrough-thickness"],
		["strokeDasharray", "stroke-dasharray"],
		["strokeDashoffset", "stroke-dashoffset"],
		["strokeLinecap", "stroke-linecap"],
		["strokeLinejoin", "stroke-linejoin"],
		["strokeMiterlimit", "stroke-miterlimit"],
		["strokeOpacity", "stroke-opacity"],
		["strokeWidth", "stroke-width"],
		["textAnchor", "text-anchor"],
		["textDecoration", "text-decoration"],
		["textRendering", "text-rendering"],
		["transformOrigin", "transform-origin"],
		["underlinePosition", "underline-position"],
		["underlineThickness", "underline-thickness"],
		["unicodeBidi", "unicode-bidi"],
		["unicodeRange", "unicode-range"],
		["unitsPerEm", "units-per-em"],
		["vAlphabetic", "v-alphabetic"],
		["vHanging", "v-hanging"],
		["vIdeographic", "v-ideographic"],
		["vMathematical", "v-mathematical"],
		["vectorEffect", "vector-effect"],
		["vertAdvY", "vert-adv-y"],
		["vertOriginX", "vert-origin-x"],
		["vertOriginY", "vert-origin-y"],
		["wordSpacing", "word-spacing"],
		["writingMode", "writing-mode"],
		["xmlnsXlink", "xmlns:xlink"],
		["xHeight", "x-height"]
	]), pi = /^[\u0000-\u001F ]*j[\r\n\t]*a[\r\n\t]*v[\r\n\t]*a[\r\n\t]*s[\r\n\t]*c[\r\n\t]*r[\r\n\t]*i[\r\n\t]*p[\r\n\t]*t[\r\n\t]*:/i;
	function mi(e) {
		return pi.test("" + e) ? "javascript:throw new Error('React has blocked a javascript: URL as a security precaution.')" : e;
	}
	function hi() {}
	var gi = null;
	function _i(e) {
		return (e = e.target || e.srcElement || window).correspondingUseElement && (e = e.correspondingUseElement), e.nodeType === 3 ? e.parentNode : e;
	}
	var vi = null, yi = null;
	function bi(e) {
		var t = nr(e);
		if (t && (e = t.stateNode)) {
			var n = e[yn] || null;
			switch (e = t.stateNode, t.type) {
				case "input":
					if (ti(e, n.value, n.defaultValue, n.defaultValue, n.checked, n.defaultChecked, n.type, n.name), t = n.name, n.type === "radio" && t != null) {
						for (n = e; n.parentNode;) n = n.parentNode;
						for (n = n.querySelectorAll("input[name=\"" + ei("" + t) + "\"][type=\"radio\"]"), t = 0; t < n.length; t++) {
							var r = n[t];
							if (r !== e && r.form === e.form) {
								var i = r[yn] || null;
								if (!i) throw Error(a(90));
								ti(r, i.value, i.defaultValue, i.defaultValue, i.checked, i.defaultChecked, i.type, i.name);
							}
						}
						for (t = 0; t < n.length; t++) (r = n[t]).form === e.form && Tr(r);
					}
					break;
				case "textarea":
					ai(e, n.value, n.defaultValue);
					break;
				case "select": (t = n.value) != null && ii(e, !!n.multiple, t, !1);
			}
		}
	}
	var xi = !1;
	function Si(e, t, n) {
		if (xi) return e(t, n);
		xi = !0;
		try {
			return e(t);
		} finally {
			if (xi = !1, (vi !== null || yi !== null) && (l4(), vi && (t = vi, e = yi, yi = vi = null, bi(t), e))) for (t = 0; t < e.length; t++) bi(e[t]);
		}
	}
	function Ci(e, t) {
		var n = e.stateNode;
		if (n === null) return null;
		var r = n[yn] || null;
		if (r === null) return null;
		switch (n = r[t], t) {
			case "onClick":
			case "onClickCapture":
			case "onDoubleClick":
			case "onDoubleClickCapture":
			case "onMouseDown":
			case "onMouseDownCapture":
			case "onMouseMove":
			case "onMouseMoveCapture":
			case "onMouseUp":
			case "onMouseUpCapture":
			case "onMouseEnter":
				(r = !r.disabled) || (e = e.type, r = e !== "button" && e !== "input" && e !== "select" && e !== "textarea"), e = !r;
				break;
			default: e = !1;
		}
		if (e) return null;
		if (n && typeof n != "function") throw Error(a(231, t, typeof n));
		return n;
	}
	var wi = typeof window < "u" && window.document !== void 0 && window.document.createElement !== void 0, Ti = !1;
	if (wi) try {
		var Ei = {};
		Object.defineProperty(Ei, "passive", { get: function() {
			Ti = !0;
		} }), window.addEventListener("test", Ei, Ei), window.removeEventListener("test", Ei, Ei);
	} catch {
		Ti = !1;
	}
	var ea = null, ta = null, na = null;
	function ra() {
		if (na) return na;
		var e, t = ta, n = t.length, r, i = "value" in ea ? ea.value : ea.textContent, a = i.length;
		for (e = 0; e < n && t[e] === i[e]; e++);
		var o = n - e;
		for (r = 1; r <= o && t[n - r] === i[a - r]; r++);
		return na = i.slice(e, 1 < r ? 1 - r : void 0);
	}
	function ia(e) {
		var t = e.keyCode;
		return "charCode" in e ? (e = e.charCode) === 0 && t === 13 && (e = 13) : e = t, e === 10 && (e = 13), 32 <= e || e === 13 ? e : 0;
	}
	function aa() {
		return !0;
	}
	function oa() {
		return !1;
	}
	function sa(e) {
		function t(t, n, r, i, a) {
			for (var o in this._reactName = t, this._targetInst = r, this.type = n, this.nativeEvent = i, this.target = a, this.currentTarget = null, e) e.hasOwnProperty(o) && (t = e[o], this[o] = t ? t(i) : i[o]);
			return this.isDefaultPrevented = (i.defaultPrevented == null ? !1 === i.returnValue : i.defaultPrevented) ? aa : oa, this.isPropagationStopped = oa, this;
		}
		return w(t.prototype, {
			preventDefault: function() {
				this.defaultPrevented = !0;
				var e = this.nativeEvent;
				e && (e.preventDefault ? e.preventDefault() : typeof e.returnValue != "unknown" && (e.returnValue = !1), this.isDefaultPrevented = aa);
			},
			stopPropagation: function() {
				var e = this.nativeEvent;
				e && (e.stopPropagation ? e.stopPropagation() : typeof e.cancelBubble != "unknown" && (e.cancelBubble = !0), this.isPropagationStopped = aa);
			},
			persist: function() {},
			isPersistent: aa
		}), t;
	}
	var ca = {
		eventPhase: 0,
		bubbles: 0,
		cancelable: 0,
		timeStamp: function(e) {
			return e.timeStamp || Date.now();
		},
		defaultPrevented: 0,
		isTrusted: 0
	}, la = sa(ca), ua = w({}, ca, {
		view: 0,
		detail: 0
	}), da = sa(ua), fa, pa, ma, ha = w({}, ua, {
		screenX: 0,
		screenY: 0,
		clientX: 0,
		clientY: 0,
		pageX: 0,
		pageY: 0,
		ctrlKey: 0,
		shiftKey: 0,
		altKey: 0,
		metaKey: 0,
		getModifierState: Ea,
		button: 0,
		buttons: 0,
		relatedTarget: function(e) {
			return e.relatedTarget === void 0 ? e.fromElement === e.srcElement ? e.toElement : e.fromElement : e.relatedTarget;
		},
		movementX: function(e) {
			return "movementX" in e ? e.movementX : (e !== ma && (ma && e.type === "mousemove" ? (fa = e.screenX - ma.screenX, pa = e.screenY - ma.screenY) : pa = fa = 0, ma = e), fa);
		},
		movementY: function(e) {
			return "movementY" in e ? e.movementY : pa;
		}
	}), ga = sa(ha), _a = sa(w({}, ha, { dataTransfer: 0 })), va = sa(w({}, ua, { relatedTarget: 0 })), ya = sa(w({}, ca, {
		animationName: 0,
		elapsedTime: 0,
		pseudoElement: 0
	})), ba = sa(w({}, ca, { clipboardData: function(e) {
		return "clipboardData" in e ? e.clipboardData : window.clipboardData;
	} })), xa = sa(w({}, ca, { data: 0 })), Sa = {
		Esc: "Escape",
		Spacebar: " ",
		Left: "ArrowLeft",
		Up: "ArrowUp",
		Right: "ArrowRight",
		Down: "ArrowDown",
		Del: "Delete",
		Win: "OS",
		Menu: "ContextMenu",
		Apps: "ContextMenu",
		Scroll: "ScrollLock",
		MozPrintableKey: "Unidentified"
	}, Ca = {
		8: "Backspace",
		9: "Tab",
		12: "Clear",
		13: "Enter",
		16: "Shift",
		17: "Control",
		18: "Alt",
		19: "Pause",
		20: "CapsLock",
		27: "Escape",
		32: " ",
		33: "PageUp",
		34: "PageDown",
		35: "End",
		36: "Home",
		37: "ArrowLeft",
		38: "ArrowUp",
		39: "ArrowRight",
		40: "ArrowDown",
		45: "Insert",
		46: "Delete",
		112: "F1",
		113: "F2",
		114: "F3",
		115: "F4",
		116: "F5",
		117: "F6",
		118: "F7",
		119: "F8",
		120: "F9",
		121: "F10",
		122: "F11",
		123: "F12",
		144: "NumLock",
		145: "ScrollLock",
		224: "Meta"
	}, wa = {
		Alt: "altKey",
		Control: "ctrlKey",
		Meta: "metaKey",
		Shift: "shiftKey"
	};
	function Ta(e) {
		var t = this.nativeEvent;
		return t.getModifierState ? t.getModifierState(e) : (e = wa[e]) ? !!t[e] : !1;
	}
	function Ea() {
		return Ta;
	}
	var eo = sa(w({}, ua, {
		key: function(e) {
			if (e.key) {
				var t = Sa[e.key] || e.key;
				if (t !== "Unidentified") return t;
			}
			return e.type === "keypress" ? (e = ia(e)) === 13 ? "Enter" : String.fromCharCode(e) : e.type === "keydown" || e.type === "keyup" ? Ca[e.keyCode] || "Unidentified" : "";
		},
		code: 0,
		location: 0,
		ctrlKey: 0,
		shiftKey: 0,
		altKey: 0,
		metaKey: 0,
		repeat: 0,
		locale: 0,
		getModifierState: Ea,
		charCode: function(e) {
			return e.type === "keypress" ? ia(e) : 0;
		},
		keyCode: function(e) {
			return e.type === "keydown" || e.type === "keyup" ? e.keyCode : 0;
		},
		which: function(e) {
			return e.type === "keypress" ? ia(e) : e.type === "keydown" || e.type === "keyup" ? e.keyCode : 0;
		}
	})), to = sa(w({}, ha, {
		pointerId: 0,
		width: 0,
		height: 0,
		pressure: 0,
		tangentialPressure: 0,
		tiltX: 0,
		tiltY: 0,
		twist: 0,
		pointerType: 0,
		isPrimary: 0
	})), no = sa(w({}, ca, { submitter: 0 })), ro = sa(w({}, ua, {
		touches: 0,
		targetTouches: 0,
		changedTouches: 0,
		altKey: 0,
		metaKey: 0,
		ctrlKey: 0,
		shiftKey: 0,
		getModifierState: Ea
	})), io = sa(w({}, ca, {
		propertyName: 0,
		elapsedTime: 0,
		pseudoElement: 0
	})), ao = sa(w({}, ha, {
		deltaX: function(e) {
			return "deltaX" in e ? e.deltaX : "wheelDeltaX" in e ? -e.wheelDeltaX : 0;
		},
		deltaY: function(e) {
			return "deltaY" in e ? e.deltaY : "wheelDeltaY" in e ? -e.wheelDeltaY : "wheelDelta" in e ? -e.wheelDelta : 0;
		},
		deltaZ: 0,
		deltaMode: 0
	})), oo = sa(w({}, ca, {
		newState: 0,
		oldState: 0,
		source: 0
	})), so = [
		9,
		13,
		27,
		32
	], co = wi && "CompositionEvent" in window, lo = null;
	wi && "documentMode" in document && (lo = document.documentMode);
	var uo = wi && "TextEvent" in window && !lo, fo = wi && (!co || lo && 8 < lo && 11 >= lo), po = " ", mo = !1;
	function ho(e, t) {
		switch (e) {
			case "keyup": return so.indexOf(t.keyCode) !== -1;
			case "keydown": return t.keyCode !== 229;
			case "keypress":
			case "mousedown":
			case "focusout": return !0;
			default: return !1;
		}
	}
	function go(e) {
		return typeof (e = e.detail) == "object" && "data" in e ? e.data : null;
	}
	var _o = !1;
	function vo(e, t) {
		switch (e) {
			case "compositionend": return go(t);
			case "keypress": return t.which === 32 ? (mo = !0, po) : null;
			case "textInput": return (e = t.data) === po && mo ? null : e;
			default: return null;
		}
	}
	function yo(e, t) {
		if (_o) return e === "compositionend" || !co && ho(e, t) ? (e = ra(), na = ta = ea = null, _o = !1, e) : null;
		switch (e) {
			case "paste": return null;
			case "keypress":
				if (!(t.ctrlKey || t.altKey || t.metaKey) || t.ctrlKey && t.altKey) {
					if (t.char && 1 < t.char.length) return t.char;
					if (t.which) return String.fromCharCode(t.which);
				}
				return null;
			case "compositionend": return fo && t.locale !== "ko" ? null : t.data;
			default: return null;
		}
	}
	var bo = {
		color: !0,
		date: !0,
		datetime: !0,
		"datetime-local": !0,
		email: !0,
		month: !0,
		number: !0,
		password: !0,
		range: !0,
		search: !0,
		tel: !0,
		text: !0,
		time: !0,
		url: !0,
		week: !0
	};
	function xo(e) {
		var t = e && e.nodeName && e.nodeName.toLowerCase();
		return t === "input" ? !!bo[e.type] : t === "textarea";
	}
	function So(e, t, n, r) {
		vi ? yi ? yi.push(r) : yi = [r] : vi = r, t = h6(t, "onChange"), 0 < t.length && (n = new la("onChange", "change", null, n, r), e.push({
			event: n,
			listeners: t
		}));
	}
	var Co = null, wo = null;
	function To(e) {
		c6(e, 0);
	}
	function Eo(e) {
		if (Tr(rr(e))) return e;
	}
	function es(e, t) {
		if (e === "change") return t;
	}
	var ts = !1;
	if (wi) {
		var ns;
		if (wi) {
			var rs = "oninput" in document;
			if (!rs) {
				var is = document.createElement("div");
				is.setAttribute("oninput", "return;"), rs = typeof is.oninput == "function";
			}
			ns = rs;
		} else ns = !1;
		ts = ns && (!document.documentMode || 9 < document.documentMode);
	}
	function as() {
		Co && (Co.detachEvent("onpropertychange", os), wo = Co = null);
	}
	function os(e) {
		if (e.propertyName === "value" && Eo(wo)) {
			var t = [];
			So(t, wo, e, _i(e)), Si(To, t);
		}
	}
	function ss(e, t, n) {
		e === "focusin" ? (as(), Co = t, wo = n, Co.attachEvent("onpropertychange", os)) : e === "focusout" && as();
	}
	function cs(e) {
		if (e === "selectionchange" || e === "keyup" || e === "keydown") return Eo(wo);
	}
	function ls(e, t) {
		if (e === "click") return Eo(t);
	}
	function us(e, t) {
		if (e === "input" || e === "change") return Eo(t);
	}
	var ds = typeof Object.is == "function" ? Object.is : function(e, t) {
		return e === t && (e !== 0 || 1 / e == 1 / t) || e !== e && t !== t;
	};
	function fs(e, t) {
		if (ds(e, t)) return !0;
		if (typeof e != "object" || !e || typeof t != "object" || !t) return !1;
		var n = Object.keys(e), r = Object.keys(t);
		if (n.length !== r.length) return !1;
		for (r = 0; r < n.length; r++) {
			var i = n[r];
			if (!ot.call(t, i) || !ds(e[i], t[i])) return !1;
		}
		return !0;
	}
	function ps(e) {
		if ((e ||= typeof document < "u" ? document : void 0) === void 0) return null;
		try {
			return e.activeElement || e.body;
		} catch {
			return e.body;
		}
	}
	function ms(e) {
		for (; e && e.firstChild;) e = e.firstChild;
		return e;
	}
	function hs(e, t) {
		var n = ms(e);
		e = 0;
		for (var r; n;) {
			if (n.nodeType === 3) {
				if (r = e + n.textContent.length, e <= t && r >= t) return {
					node: n,
					offset: t - e
				};
				e = r;
			}
			e: {
				for (; n;) {
					if (n.nextSibling) {
						n = n.nextSibling;
						break e;
					}
					n = n.parentNode;
				}
				n = void 0;
			}
			n = ms(n);
		}
	}
	function gs(e, t) {
		return e && t ? e === t ? !0 : e && e.nodeType === 3 ? !1 : t && t.nodeType === 3 ? gs(e, t.parentNode) : "contains" in e ? e.contains(t) : e.compareDocumentPosition ? !!(e.compareDocumentPosition(t) & 16) : !1 : !1;
	}
	function _s(e) {
		e = e != null && e.ownerDocument != null && e.ownerDocument.defaultView != null ? e.ownerDocument.defaultView : window;
		for (var t = ps(e.document); t instanceof e.HTMLIFrameElement;) {
			try {
				var n = typeof t.contentWindow.location.href == "string";
			} catch {
				n = !1;
			}
			if (n) e = t.contentWindow;
			else break;
			t = ps(e.document);
		}
		return t;
	}
	function vs(e) {
		var t = e && e.nodeName && e.nodeName.toLowerCase();
		return t && (t === "input" && (e.type === "text" || e.type === "search" || e.type === "tel" || e.type === "url" || e.type === "password") || t === "textarea" || e.contentEditable === "true");
	}
	var ys = wi && "documentMode" in document && 11 >= document.documentMode, bs = null, xs = null, Ss = null, Cs = !1;
	function ws(e, t, n) {
		var r = n.window === n ? n.document : n.nodeType === 9 ? n : n.ownerDocument;
		Cs || bs == null || bs !== ps(r) || (r = bs, "selectionStart" in r && vs(r) ? r = {
			start: r.selectionStart,
			end: r.selectionEnd
		} : (r = (r.ownerDocument && r.ownerDocument.defaultView || window).getSelection(), r = {
			anchorNode: r.anchorNode,
			anchorOffset: r.anchorOffset,
			focusNode: r.focusNode,
			focusOffset: r.focusOffset
		}), Ss && fs(Ss, r) || (Ss = r, r = h6(xs, "onSelect"), 0 < r.length && (t = new la("onSelect", "select", null, t, n), e.push({
			event: t,
			listeners: r
		}), t.target = bs)));
	}
	function Ts(e, t) {
		var n = {};
		return n[e.toLowerCase()] = t.toLowerCase(), n["Webkit" + e] = "webkit" + t, n["Moz" + e] = "moz" + t, n;
	}
	var Es = {
		animationend: Ts("Animation", "AnimationEnd"),
		animationiteration: Ts("Animation", "AnimationIteration"),
		animationstart: Ts("Animation", "AnimationStart"),
		transitionrun: Ts("Transition", "TransitionRun"),
		transitionstart: Ts("Transition", "TransitionStart"),
		transitioncancel: Ts("Transition", "TransitionCancel"),
		transitionend: Ts("Transition", "TransitionEnd")
	}, ec = {}, tc = {};
	wi && (tc = document.createElement("div").style, "AnimationEvent" in window || (delete Es.animationend.animation, delete Es.animationiteration.animation, delete Es.animationstart.animation), "TransitionEvent" in window || delete Es.transitionend.transition);
	function nc(e) {
		if (ec[e]) return ec[e];
		if (!Es[e]) return e;
		var t = Es[e], n;
		for (n in t) if (t.hasOwnProperty(n) && n in tc) return ec[e] = t[n];
		return e;
	}
	var rc = nc("animationend"), ic = nc("animationiteration"), ac = nc("animationstart"), oc = nc("transitionrun"), sc = nc("transitionstart"), cc = nc("transitioncancel"), lc = nc("transitionend"), uc = /* @__PURE__ */ new Map(), dc = "abort auxClick beforeToggle cancel canPlay canPlayThrough click close contextMenu copy cut drag dragEnd dragEnter dragExit dragLeave dragOver dragStart drop durationChange emptied encrypted ended error fullscreenChange fullscreenError gotPointerCapture input invalid keyDown keyPress keyUp load loadedData loadedMetadata loadStart lostPointerCapture mouseDown mouseMove mouseOut mouseOver mouseUp paste pause play playing pointerCancel pointerDown pointerMove pointerOut pointerOver pointerUp progress rateChange reset resize seeked seeking stalled submit suspend timeUpdate touchCancel touchEnd touchStart volumeChange scroll toggle touchMove waiting wheel".split(" ");
	dc.push("scrollEnd");
	function fc(e, t) {
		uc.set(e, t), lr(t, [e]);
	}
	var pc = 0;
	function mc(e, t) {
		if (e.name != null && e.name !== "auto") return e.name;
		if (t.autoName !== null) return t.autoName;
		e = _2.identifierPrefix;
		var n = pc++;
		return e = "_" + e + "t_" + n.toString(32) + "_", t.autoName = e;
	}
	function hc(e) {
		if (e == null || typeof e == "string") return e;
		var t = null, n = T2;
		if (n !== null) for (var r = 0; r < n.length; r++) {
			var i = e[n[r]];
			if (i != null) {
				if (i === "none") return "none";
				t = t == null ? i : t + (" " + i);
			}
		}
		return t ?? e.default;
	}
	function gc(e, t) {
		return e = hc(e), (t = hc(t)) == null ? e === "auto" ? null : e : t === "auto" ? null : t;
	}
	var _c = typeof reportError == "function" ? reportError : function(e) {
		if (typeof window == "object" && typeof window.ErrorEvent == "function") {
			var t = new window.ErrorEvent("error", {
				bubbles: !0,
				cancelable: !0,
				message: typeof e == "object" && e && typeof e.message == "string" ? String(e.message) : String(e),
				error: e
			});
			if (!window.dispatchEvent(t)) return;
		} else if (typeof process == "object" && typeof process.emit == "function") {
			process.emit("uncaughtException", e);
			return;
		}
		console.error(e);
	}, vc = [], yc = 0, bc = 0;
	function xc() {
		for (var e = yc, t = bc = yc = 0; t < e;) {
			var n = vc[t];
			vc[t++] = null;
			var r = vc[t];
			vc[t++] = null;
			var i = vc[t];
			vc[t++] = null;
			var a = vc[t];
			if (vc[t++] = null, r !== null && i !== null) {
				var o = r.pending;
				o === null ? i.next = i : (i.next = o.next, o.next = i), r.pending = i;
			}
			a !== 0 && Tc(n, i, a);
		}
	}
	function Sc(e, t, n, r) {
		vc[yc++] = e, vc[yc++] = t, vc[yc++] = n, vc[yc++] = r, bc |= r, e.lanes |= r, (e = e.alternate) !== null && (e.lanes |= r);
	}
	function Cc(e, t, n, r) {
		return Sc(e, t, n, r), Ec(e);
	}
	function wc(e, t) {
		return Sc(e, null, null, t), Ec(e);
	}
	function Tc(e, t, n) {
		e.lanes |= n;
		var r = e.alternate;
		r !== null && (r.lanes |= n);
		for (var i = !1, a = e.return; a !== null;) a.childLanes |= n, (r = a.alternate) !== null && (r.childLanes |= n), a.tag === 22 && ((e = a.stateNode) === null || e._visibility & 1 || (i = !0)), e = a, a = a.return;
		return e.tag === 3 ? (a = e.stateNode, i && t !== null && (i = 31 - St(n), e = a.hiddenUpdates, (r = e[i]) === null ? e[i] = [t] : r.push(t), t.lane = n | 536870912), a) : null;
	}
	function Ec(e) {
		if (50 < E2) throw E2 = 0, e4 = null, Error(a(185));
		for (var t = e.return; t !== null;) e = t, t = e.return;
		return e.tag === 3 ? e.stateNode : null;
	}
	var el = {};
	function tl(e, t, n, r) {
		this.tag = e, this.key = n, this.sibling = this.child = this.return = this.stateNode = this.type = this.elementType = null, this.index = 0, this.refCleanup = this.ref = null, this.pendingProps = t, this.dependencies = this.memoizedState = this.updateQueue = this.memoizedProps = null, this.mode = r, this.subtreeFlags = this.flags = 0, this.deletions = null, this.childLanes = this.lanes = 0, this.alternate = null;
	}
	function nl(e, t, n, r) {
		return new tl(e, t, n, r);
	}
	function rl(e) {
		return !(!(e = e.prototype) || !e.isReactComponent);
	}
	function il(e, t) {
		var n = e.alternate;
		return n === null ? (n = nl(e.tag, t, e.key, e.mode), n.elementType = e.elementType, n.type = e.type, n.stateNode = e.stateNode, n.alternate = e, e.alternate = n) : (n.pendingProps = t, n.type = e.type, n.flags = 0, n.subtreeFlags = 0, n.deletions = null), n.flags = e.flags & 0x47f00000, n.childLanes = e.childLanes, n.lanes = e.lanes, n.child = e.child, n.memoizedProps = e.memoizedProps, n.memoizedState = e.memoizedState, n.updateQueue = e.updateQueue, t = e.dependencies, n.dependencies = t === null ? null : {
			lanes: t.lanes,
			firstContext: t.firstContext
		}, n.sibling = e.sibling, n.index = e.index, n.ref = e.ref, n.refCleanup = e.refCleanup, n;
	}
	function al(e, t) {
		e.flags &= 0x47f00002;
		var n = e.alternate;
		return n === null ? (e.childLanes = 0, e.lanes = t, e.child = null, e.subtreeFlags = 0, e.memoizedProps = null, e.memoizedState = null, e.updateQueue = null, e.dependencies = null, e.stateNode = null) : (e.childLanes = n.childLanes, e.lanes = n.lanes, e.child = n.child, e.subtreeFlags = 0, e.deletions = null, e.memoizedProps = n.memoizedProps, e.memoizedState = n.memoizedState, e.updateQueue = n.updateQueue, e.type = n.type, t = n.dependencies, e.dependencies = t === null ? null : {
			lanes: t.lanes,
			firstContext: t.firstContext
		}), e;
	}
	function ol(e, t, n, r, i, o) {
		var s = 0;
		if (typeof (r = e) == "function") rl(r) && (s = 1);
		else if (typeof r == "string") s = r5(e, n, ve.current) ? 26 : e === "html" || e === "head" || e === "body" ? 27 : 5;
		else e: switch (r) {
			case re: return e = nl(31, n, t, i), e.elementType = re, e.lanes = o, e;
			case O: return sl(n.children, i, o, t);
			case ee:
				s = 8, i |= 24;
				break;
			case k: return e = nl(12, n, t, i | 2), e.elementType = k, e.lanes = o, e;
			case M: return e = nl(13, n, t, i), e.elementType = M, e.lanes = o, e;
			case ne: return e = nl(19, n, t, i), e.elementType = ne, e.lanes = o, e;
			case ie:
			case oe: return e = i | 32, e = nl(30, n, t, e), e.elementType = oe, e.lanes = o, e.stateNode = {
				autoName: null,
				paired: null,
				clones: null,
				ref: null
			}, e;
			default:
				if (typeof r == "object" && r) switch (r.$$typeof) {
					case j:
						s = 10;
						break e;
					case A:
						s = 9;
						break e;
					case te:
						s = 11;
						break e;
					case N:
						s = 14;
						break e;
					case P:
						s = 16, r = null;
						break e;
				}
				s = 29, n = Error(a(130, e === null ? "null" : typeof e, "")), r = null;
		}
		return t = nl(s, n, t, i), t.elementType = e, t.type = r, t.lanes = o, t;
	}
	function sl(e, t, n, r) {
		return e = nl(7, e, r, t), e.lanes = n, e;
	}
	function cl(e, t, n) {
		return e = nl(6, e, null, t), e.lanes = n, e;
	}
	function ll(e) {
		var t = nl(18, null, null, 0);
		return t.stateNode = e, t;
	}
	function ul(e, t, n) {
		return t = nl(4, e.children === null ? [] : e.children, e.key, t), t.lanes = n, t.stateNode = {
			containerInfo: e.containerInfo,
			pendingChildren: null,
			implementation: e.implementation
		}, t;
	}
	var dl = /* @__PURE__ */ new WeakMap();
	function fl(e, t) {
		if (typeof e == "object" && e) {
			var n = dl.get(e);
			return n === void 0 ? (t = {
				value: e,
				source: t,
				stack: at(t)
			}, dl.set(e, t), t) : n;
		}
		return {
			value: e,
			source: t,
			stack: at(t)
		};
	}
	var pl = [], ml = 0, hl = null, gl = 0, _l = [], vl = 0, yl = null, bl = 1, xl = "";
	function Sl(e, t) {
		pl[ml++] = gl, pl[ml++] = hl, hl = e, gl = t;
	}
	function Cl(e, t, n) {
		_l[vl++] = bl, _l[vl++] = xl, _l[vl++] = yl, yl = e;
		var r = bl;
		e = xl;
		var i = 32 - St(r) - 1;
		r &= ~(1 << i), n += 1;
		var a = 32 - St(t) + i;
		if (30 < a) {
			var o = i - i % 5;
			a = (r & (1 << o) - 1).toString(32), r >>= o, i -= o, bl = 1 << 32 - St(t) + i | n << i | r, xl = a + e;
		} else bl = 1 << a | n << i | r, xl = e;
	}
	function wl(e) {
		e.return !== null && (Sl(e, 1), Cl(e, 1, 0));
	}
	function Tl(e) {
		for (; e === hl;) hl = pl[--ml], pl[ml] = null, gl = pl[--ml], pl[ml] = null;
		for (; e === yl;) yl = _l[--vl], _l[vl] = null, xl = _l[--vl], _l[vl] = null, bl = _l[--vl], _l[vl] = null;
	}
	function El(e, t) {
		_l[vl++] = bl, _l[vl++] = xl, _l[vl++] = yl, bl = t.id, xl = t.overflow, yl = e;
	}
	var eu = null, V = null, H = !1, tu = null, nu = !1, ru = Error(a(519));
	function iu(e) {
		throw uu(fl(Error(a(418, 1 < arguments.length && arguments[1] !== void 0 && arguments[1] ? "text" : "HTML", "")), e)), ru;
	}
	function au(e) {
		var t = e.stateNode, n = e.type, r = e.memoizedProps;
		switch (t[vn] = e, t[yn] = r, n) {
			case "dialog":
				Q("cancel", t), Q("close", t);
				break;
			case "iframe":
			case "object":
			case "embed":
				Q("load", t);
				break;
			case "video":
			case "audio":
				for (n = 0; n < o6.length; n++) Q(o6[n], t);
				break;
			case "source":
				Q("error", t);
				break;
			case "img":
			case "image":
			case "link":
				Q("error", t), Q("load", t);
				break;
			case "details":
				Q("toggle", t);
				break;
			case "input":
				Q("invalid", t), ni(t, r.value, r.defaultValue, r.checked, r.defaultChecked, r.type, r.name, !0);
				break;
			case "select":
				Q("invalid", t);
				break;
			case "textarea": Q("invalid", t), oi(t, r.value, r.defaultValue, r.children);
		}
		typeof (n = r.children) != "string" && typeof n != "number" && typeof n != "bigint" || t.textContent === "" + n || !0 === r.suppressHydrationWarning || x6(t.textContent, n) ? (r.popover != null && (Q("beforetoggle", t), Q("toggle", t)), r.onScroll != null && Q("scroll", t), r.onScrollEnd != null && Q("scrollend", t), r.onClick != null && (t.onclick = hi), t = !0) : t = !1, t || iu(e, !0);
	}
	function ou(e) {
		for (eu = e.return; eu;) switch (eu.tag) {
			case 5:
			case 31:
			case 13:
				nu = !1;
				return;
			case 27:
			case 3:
				nu = !0;
				return;
			default: eu = eu.return;
		}
	}
	function su(e) {
		if (e !== eu) return !1;
		if (!H) return ou(e), H = !0, !1;
		var t = e.tag, n;
		if ((n = t !== 3 && t !== 27) && ((n = t === 5) && (n = e.type, n = n === "form" || n === "button" || sb(e.type, e.memoizedProps)), n = !n), n && V && iu(e), ou(e), t === 13) {
			if (e = e.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(317));
			V = ix(e);
		} else if (t === 31) {
			if (e = e.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(317));
			V = ix(e);
		} else t === 27 ? (t = V, hb(e.type) ? (e = rx, rx = null, V = e) : V = t) : V = eu ? nx(e.stateNode.nextSibling) : null;
		return !0;
	}
	function cu() {
		V = eu = null, H = !1;
	}
	function lu() {
		var e = tu;
		return e !== null && (l2 === null ? l2 = e : l2.push.apply(l2, e), tu = null), e;
	}
	function uu(e) {
		tu === null ? tu = [e] : tu.push(e);
	}
	var du = ge(null), fu = null, pu = null;
	function mu(e, t, n) {
		L(du, t._currentValue), t._currentValue = n;
	}
	function hu(e) {
		e._currentValue = du.current, _e(du);
	}
	function gu(e, t, n) {
		for (; e !== null;) {
			var r = e.alternate;
			if ((e.childLanes & t) === t ? r !== null && (r.childLanes & t) !== t && (r.childLanes |= t) : (e.childLanes |= t, r !== null && (r.childLanes |= t)), e === n) break;
			e = e.return;
		}
	}
	function _u(e, t, n, r) {
		var i = e.child;
		for (i !== null && (i.return = e); i !== null;) {
			var o = i.dependencies;
			if (o !== null) {
				var s = i.child;
				o = o.firstContext;
				e: for (; o !== null;) {
					var c = o;
					o = i;
					for (var l = 0; l < t.length; l++) if (c.context === t[l]) {
						o.lanes |= n, (c = o.alternate) !== null && (c.lanes |= n), gu(o.return, n, e), r || (s = null);
						break e;
					}
					o = c.next;
				}
			} else if (i.tag === 18) {
				if ((s = i.return) === null) throw Error(a(341));
				s.lanes |= n, (o = s.alternate) !== null && (o.lanes |= n), gu(s, n, e), s = null;
			} else i.tag === 13 && i.memoizedState !== null && i.memoizedState.dehydrated === null ? (i.lanes |= n, (s = i.alternate) !== null && (s.lanes |= n), gu(i.return, n, e), s = i.child, s = s === null ? null : s.sibling) : s = i.child;
			if (s !== null) s.return = i;
			else for (s = i; s !== null;) {
				if (s === e) {
					s = null;
					break;
				}
				if ((i = s.sibling) !== null) {
					i.return = s.return, s = i;
					break;
				}
				s = s.return;
			}
			i = s;
		}
	}
	function vu(e, t, n, r) {
		e = null;
		for (var i = t, o = !1; i !== null;) {
			if (!o) {
				if (i.flags & 524288) o = !0;
				else if (i.flags & 262144) break;
			}
			if (i.tag === 10) {
				var s = i.alternate;
				if (s === null) throw Error(a(387));
				if ((s = s.memoizedProps) !== null) {
					var c = i.type;
					ds(i.pendingProps.value, s.value) || (e === null ? e = [c] : e.push(c));
				}
			} else if (i === xe.current) {
				if ((s = i.alternate) === null) throw Error(a(387));
				s.memoizedState.memoizedState !== i.memoizedState.memoizedState && (e === null ? e = [_5] : e.push(_5));
			}
			i = i.return;
		}
		return e !== null && _u(t, e, n, r), t.flags |= 262144, e !== null;
	}
	function yu(e) {
		for (e = e.firstContext; e !== null;) {
			if (!ds(e.context._currentValue, e.memoizedValue)) return !0;
			e = e.next;
		}
		return !1;
	}
	function bu(e) {
		fu = e, pu = null, (e = e.dependencies) !== null && (e.firstContext = null);
	}
	function xu(e) {
		return Cu(fu, e);
	}
	function Su(e, t) {
		return fu === null && bu(e), Cu(e, t);
	}
	function Cu(e, t) {
		var n = t._currentValue;
		if (t = {
			context: t,
			memoizedValue: n,
			next: null
		}, pu === null) {
			if (e === null) throw Error(a(308));
			pu = t, e.dependencies = {
				lanes: 0,
				firstContext: t
			}, e.flags |= 524288;
		} else pu = pu.next = t;
		return n;
	}
	var wu = typeof AbortController < "u" ? AbortController : function() {
		var e = [], t = this.signal = {
			aborted: !1,
			addEventListener: function(t, n) {
				e.push(n);
			}
		};
		this.abort = function() {
			t.aborted = !0, e.forEach(function(e) {
				return e();
			});
		};
	}, Tu = t.unstable_scheduleCallback, Eu = t.unstable_NormalPriority, ed = {
		$$typeof: j,
		Consumer: null,
		Provider: null,
		_currentValue: null,
		_currentValue2: null,
		_threadCount: 0
	};
	function td() {
		return {
			controller: new wu(),
			data: /* @__PURE__ */ new Map(),
			refCount: 0
		};
	}
	function nd(e) {
		e.refCount--, e.refCount === 0 && Tu(Eu, function() {
			e.controller.abort();
		});
	}
	function rd(e, t) {
		if (e.pendingLanes & 4194048) {
			var n = e.transitionTypes;
			for (n === null && (n = e.transitionTypes = []), e = 0; e < t.length; e++) {
				var r = t[e];
				n.indexOf(r) === -1 && n.push(r);
			}
		}
	}
	var id = null, ad = null, od = 0, sd = 0, cd = null;
	function ld(e, t) {
		if (ad === null) {
			var n = ad = [];
			od = 0, sd = t6(), cd = {
				status: "pending",
				value: void 0,
				then: function(e) {
					n.push(e);
				}
			};
		}
		return od++, t.then(ud, ud), t;
	}
	function ud() {
		if (--od === 0 && (id = null, ad !== null)) {
			cd !== null && (cd.status = "fulfilled");
			var e = ad;
			ad = null, sd = 0, cd = null;
			for (var t = 0; t < e.length; t++) (0, e[t])();
		}
	}
	function dd(e, t) {
		var n = [], r = {
			status: "pending",
			value: null,
			reason: null,
			then: function(e) {
				n.push(e);
			}
		};
		return e.then(function() {
			r.status = "fulfilled", r.value = t;
			for (var e = 0; e < n.length; e++) (0, n[e])(t);
		}, function(e) {
			for (r.status = "rejected", r.reason = e, e = 0; e < n.length; e++) (0, n[e])(void 0);
		}), r;
	}
	var fd = F.S;
	F.S = function(e, t) {
		if (f2 = ut(), typeof t == "object" && t && typeof t.then == "function" && ld(e, t), id !== null) for (var n = h3; n !== null;) rd(n, id), n = n.next;
		if ((n = e.types) !== null) {
			for (var r = h3; r !== null;) rd(r, n), r = r.next;
			if (sd !== 0) {
				(r = id) === null && (r = id = []);
				for (var i = 0; i < n.length; i++) {
					var a = n[i];
					r.indexOf(a) === -1 && r.push(a);
				}
			}
		}
		fd !== null && fd(e, t);
	};
	var pd = ge(null);
	function md() {
		var e = pd.current;
		return e === null ? q.pooledCache : e;
	}
	function hd(e, t) {
		t === null ? L(pd, pd.current) : L(pd, t.pool);
	}
	function gd() {
		var e = md();
		return e === null ? null : {
			parent: ed._currentValue,
			pool: e
		};
	}
	var _d = Error(a(460)), vd = Error(a(474)), yd = Error(a(542)), bd = { then: function() {} };
	function xd(e) {
		return (e = e.status) === "fulfilled" || e === "rejected";
	}
	function Sd(e, t, n) {
		switch ((n = e[n]) === void 0 ? e.push(t) : n !== t && (t.then(hi, hi), t = n), t.status) {
			case "fulfilled": return t.value;
			case "rejected": throw e = t.reason, Ed(e), e === void 0 && !("reason" in t) ? Error(a(600)) : e;
			default:
				if (typeof t.status == "string") t.then(hi, hi);
				else {
					if ((e = q) !== null && 100 < e.shellSuspendCounter) throw Error(a(482));
					e = t, e.status = "pending", e.then(function(e) {
						if (t.status === "pending") {
							var n = t;
							n.status = "fulfilled", n.value = e;
						}
					}, function(e) {
						if (t.status === "pending") {
							var n = t;
							n.status = "rejected", n.reason = e;
						}
					});
				}
				switch (t.status) {
					case "fulfilled": return t.value;
					case "rejected": throw e = t.reason, Ed(e), e;
				}
				throw wd = t, _d;
		}
	}
	function Cd(e) {
		try {
			return (0, e._init)(e._payload);
		} catch (e) {
			throw typeof e == "object" && e && typeof e.then == "function" ? (wd = e, _d) : e;
		}
	}
	var wd = null;
	function Td() {
		if (wd === null) throw Error(a(459));
		var e = wd;
		return wd = null, e;
	}
	function Ed(e) {
		if (e === _d || e === yd) throw Error(a(483));
	}
	var ef = null, tf = 0;
	function nf(e) {
		var t = tf;
		return tf += 1, ef === null && (ef = []), Sd(ef, e, t);
	}
	function rf(e, t) {
		t = t.props.ref, e.ref = t === void 0 ? null : t;
	}
	function af(e, t) {
		throw t.$$typeof === T ? Error(a(525)) : (e = Object.prototype.toString.call(t), Error(a(31, e === "[object Object]" ? "object with keys {" + Object.keys(t).join(", ") + "}" : e)));
	}
	function of(e) {
		function t(t, n) {
			if (e) {
				var r = t.deletions;
				r === null ? (t.deletions = [n], t.flags |= 16) : r.push(n);
			}
		}
		function n(n, r) {
			if (!e) return null;
			for (; r !== null;) t(n, r), r = r.sibling;
			return null;
		}
		function r(e) {
			for (var t = /* @__PURE__ */ new Map(); e !== null;) e.key === null ? t.set(e.index, e) : t.set(e.key, e), e = e.sibling;
			return t;
		}
		function i(e, t) {
			return e = il(e, t), e.index = 0, e.sibling = null, e;
		}
		function o(t, n, r) {
			return t.index = r, e ? (r = t.alternate) === null ? (t.flags |= 0x8000002, n) : (r = r.index) < n ? (t.flags |= 2, n) : r : (t.flags |= 1048576, n);
		}
		function s(t) {
			return e && t.alternate === null && (t.flags |= 0x8000002), t;
		}
		function c(e, t, n, r) {
			return t === null || t.tag !== 6 ? (t = cl(n, e.mode, r), t.return = e, t) : (t = i(t, n), t.return = e, t);
		}
		function l(e, t, n, r) {
			var a = n.type;
			return a === O ? (e = d(e, t, n.props.children, r, n.key), rf(e, n), e) : t !== null && (t.elementType === a || typeof a == "object" && a && a.$$typeof === P && Cd(a) === t.type) ? (t = i(t, n.props), rf(t, n), t.return = e, t) : (t = ol(n.type, n.key, n.props, null, e.mode, r), rf(t, n), t.return = e, t);
		}
		function u(e, t, n, r) {
			return t === null || t.tag !== 4 || t.stateNode.containerInfo !== n.containerInfo || t.stateNode.implementation !== n.implementation ? (t = ul(n, e.mode, r), t.return = e, t) : (t = i(t, n.children || []), t.return = e, t);
		}
		function d(e, t, n, r, a) {
			return t === null || t.tag !== 7 ? (t = sl(n, e.mode, r, a), t.return = e, t) : (t = i(t, n), t.return = e, t);
		}
		function f(e, t, n) {
			if (typeof t == "string" && t !== "" || typeof t == "number" || typeof t == "bigint") return t = cl("" + t, e.mode, n), t.return = e, t;
			if (typeof t == "object" && t) {
				switch (t.$$typeof) {
					case E: return n = ol(t.type, t.key, t.props, null, e.mode, n), rf(n, t), n.return = e, n;
					case D: return t = ul(t, e.mode, n), t.return = e, t;
					case P: return t = Cd(t), f(e, t, n);
				}
				if (fe(t) || le(t)) return t = sl(t, e.mode, n, null), t.return = e, t;
				if (typeof t.then == "function") return f(e, nf(t), n);
				if (t.$$typeof === j) return f(e, Su(e, t), n);
				af(e, t);
			}
			return null;
		}
		function p(e, t, n, r) {
			var i = t === null ? null : t.key;
			if (typeof n == "string" && n !== "" || typeof n == "number" || typeof n == "bigint") return i === null ? c(e, t, "" + n, r) : null;
			if (typeof n == "object" && n) {
				switch (n.$$typeof) {
					case E: return n.key === i ? l(e, t, n, r) : null;
					case D: return n.key === i ? u(e, t, n, r) : null;
					case P: return n = Cd(n), p(e, t, n, r);
				}
				if (fe(n) || le(n)) return i === null ? d(e, t, n, r, null) : null;
				if (typeof n.then == "function") return p(e, t, nf(n), r);
				if (n.$$typeof === j) return p(e, t, Su(e, n), r);
				af(e, n);
			}
			return null;
		}
		function m(e, t, n, r, i) {
			if (typeof r == "string" && r !== "" || typeof r == "number" || typeof r == "bigint") return e = e.get(n) || null, c(t, e, "" + r, i);
			if (typeof r == "object" && r) {
				switch (r.$$typeof) {
					case E: return e = e.get(r.key === null ? n : r.key) || null, l(t, e, r, i);
					case D: return e = e.get(r.key === null ? n : r.key) || null, u(t, e, r, i);
					case P: return r = Cd(r), m(e, t, n, r, i);
				}
				if (fe(r) || le(r)) return e = e.get(n) || null, d(t, e, r, i, null);
				if (typeof r.then == "function") return m(e, t, n, nf(r), i);
				if (r.$$typeof === j) return m(e, t, n, Su(t, r), i);
				af(t, r);
			}
			return null;
		}
		function h(i, a, s, c) {
			for (var l = null, u = null, d = a, h = a = 0, g = null; d !== null && h < s.length; h++) {
				d.index > h ? (g = d, d = null) : g = d.sibling;
				var _ = p(i, d, s[h], c);
				if (_ === null) {
					d === null && (d = g);
					break;
				}
				e && d && _.alternate === null && t(i, d), a = o(_, a, h), u === null ? l = _ : u.sibling = _, u = _, d = g;
			}
			if (h === s.length) return n(i, d), H && Sl(i, h), l;
			if (d === null) {
				for (; h < s.length; h++) (d = f(i, s[h], c)) !== null && (a = o(d, a, h), u === null ? l = d : u.sibling = d, u = d);
				return H && Sl(i, h), l;
			}
			for (d = r(d); h < s.length; h++) (g = m(d, i, h, s[h], c)) !== null && (e && (_ = g.alternate) !== null && d.delete(_.key === null ? h : _.key), a = o(g, a, h), u === null ? l = g : u.sibling = g, u = g);
			return e && d.forEach(function(e) {
				return t(i, e);
			}), H && Sl(i, h), l;
		}
		function g(i, s, c, l) {
			if (c == null) throw Error(a(151));
			for (var u = null, d = null, h = s, g = s = 0, _ = null, v = c.next(); h !== null && !v.done; g++, v = c.next()) {
				h.index > g ? (_ = h, h = null) : _ = h.sibling;
				var y = p(i, h, v.value, l);
				if (y === null) {
					h === null && (h = _);
					break;
				}
				e && h && y.alternate === null && t(i, h), s = o(y, s, g), d === null ? u = y : d.sibling = y, d = y, h = _;
			}
			if (v.done) return n(i, h), H && Sl(i, g), u;
			if (h === null) {
				for (; !v.done; g++, v = c.next()) (v = f(i, v.value, l)) !== null && (s = o(v, s, g), d === null ? u = v : d.sibling = v, d = v);
				return H && Sl(i, g), u;
			}
			for (h = r(h); !v.done; g++, v = c.next()) (v = m(h, i, g, v.value, l)) !== null && (e && (_ = v.alternate) !== null && h.delete(_.key === null ? g : _.key), s = o(v, s, g), d === null ? u = v : d.sibling = v, d = v);
			return e && h.forEach(function(e) {
				return t(i, e);
			}), H && Sl(i, g), u;
		}
		function _(e, r, o, c) {
			if (typeof o == "object" && o && o.type === O && o.key === null && o.props.ref === void 0 && (o = o.props.children), typeof o == "object" && o) {
				switch (o.$$typeof) {
					case E:
						e: {
							for (var l = o.key; r !== null;) {
								if (r.key === l) {
									if ((l = o.type) === O) {
										if (r.tag === 7) {
											n(e, r.sibling), c = i(r, o.props.children), rf(c, o), c.return = e, e = c;
											break e;
										}
									} else if (r.elementType === l || typeof l == "object" && l && l.$$typeof === P && Cd(l) === r.type) {
										n(e, r.sibling), c = i(r, o.props), rf(c, o), c.return = e, e = c;
										break e;
									}
									n(e, r);
									break;
								}
								t(e, r), r = r.sibling;
							}
							o.type === O ? (c = sl(o.props.children, e.mode, c, o.key), rf(c, o), c.return = e, e = c) : (c = ol(o.type, o.key, o.props, null, e.mode, c), rf(c, o), c.return = e, e = c);
						}
						return s(e);
					case D:
						e: {
							for (l = o.key; r !== null;) {
								if (r.key === l) {
									if (r.tag === 4 && r.stateNode.containerInfo === o.containerInfo && r.stateNode.implementation === o.implementation) {
										n(e, r.sibling), c = i(r, o.children || []), c.return = e, e = c;
										break e;
									}
									n(e, r);
									break;
								}
								t(e, r), r = r.sibling;
							}
							c = ul(o, e.mode, c), c.return = e, e = c;
						}
						return s(e);
					case P: return o = Cd(o), _(e, r, o, c);
				}
				if (fe(o)) return h(e, r, o, c);
				if (le(o)) {
					if (typeof (l = le(o)) != "function") throw Error(a(150));
					return o = l.call(o), g(e, r, o, c);
				}
				if (typeof o.then == "function") return _(e, r, nf(o), c);
				if (o.$$typeof === j) return _(e, r, Su(e, o), c);
				af(e, o);
			}
			return typeof o == "string" && o !== "" || typeof o == "number" || typeof o == "bigint" ? (o = "" + o, r !== null && r.tag === 6 ? (n(e, r.sibling), c = i(r, o), c.return = e, e = c) : (n(e, r), c = cl(o, e.mode, c), c.return = e, e = c), s(e)) : n(e, r);
		}
		return function(e, t, n, r) {
			try {
				tf = 0;
				var i = _(e, t, n, r);
				return ef = null, i;
			} catch (t) {
				if (t === _d || t === yd) throw t;
				var a = nl(29, t, null, e.mode);
				return a.lanes = r, a.return = e, a;
			}
		};
	}
	var sf = of(!0), cf = of(!1), lf = !1;
	function uf(e) {
		e.updateQueue = {
			baseState: e.memoizedState,
			firstBaseUpdate: null,
			lastBaseUpdate: null,
			shared: {
				pending: null,
				lanes: 0,
				hiddenCallbacks: null
			},
			callbacks: null
		};
	}
	function df(e, t) {
		e = e.updateQueue, t.updateQueue === e && (t.updateQueue = {
			baseState: e.baseState,
			firstBaseUpdate: e.firstBaseUpdate,
			lastBaseUpdate: e.lastBaseUpdate,
			shared: e.shared,
			callbacks: null
		});
	}
	function ff(e) {
		return {
			lane: e,
			tag: 0,
			payload: null,
			callback: null,
			next: null
		};
	}
	function pf(e, t, n) {
		var r = e.updateQueue;
		if (r === null) return null;
		if (r = r.shared, K & 2) {
			var i = r.pending;
			return i === null ? t.next = t : (t.next = i.next, i.next = t), r.pending = t, t = Ec(e), Tc(e, null, n), t;
		}
		return Sc(e, r, t, n), Ec(e);
	}
	function mf(e, t, n) {
		if ((t = t.updateQueue) !== null && (t = t.shared, n & 4194048)) {
			var r = t.lanes;
			r &= e.pendingLanes, n |= r, t.lanes = n, dn(e, n);
		}
	}
	function hf(e, t) {
		var n = e.updateQueue, r = e.alternate;
		if (r !== null && (r = r.updateQueue, n === r)) {
			var i = null, a = null;
			if ((n = n.firstBaseUpdate) !== null) {
				do {
					var o = {
						lane: n.lane,
						tag: n.tag,
						payload: n.payload,
						callback: null,
						next: null
					};
					a === null ? i = a = o : a = a.next = o, n = n.next;
				} while (n !== null);
				a === null ? i = a = t : a = a.next = t;
			} else i = a = t;
			n = {
				baseState: r.baseState,
				firstBaseUpdate: i,
				lastBaseUpdate: a,
				shared: r.shared,
				callbacks: r.callbacks
			}, e.updateQueue = n;
		} else (e = n.lastBaseUpdate) === null ? n.firstBaseUpdate = t : e.next = t, n.lastBaseUpdate = t;
	}
	var gf = !1;
	function _f() {
		if (gf) {
			var e = cd;
			if (e !== null) throw e;
		}
	}
	function vf(e, t, n, r) {
		gf = !1;
		var i = e.updateQueue;
		lf = !1;
		var a = i.firstBaseUpdate, o = i.lastBaseUpdate, s = i.shared.pending;
		if (s !== null) {
			i.shared.pending = null;
			var c = s, l = c.next;
			c.next = null, o === null ? a = l : o.next = l, o = c;
			var u = e.alternate;
			u !== null && (u = u.updateQueue, (s = u.lastBaseUpdate) !== o && (s === null ? u.firstBaseUpdate = l : s.next = l, u.lastBaseUpdate = c));
		}
		if (a !== null) {
			var d = i.baseState;
			o = 0, u = l = c = null, s = a;
			do {
				var f = s.lane & -536870913, p = f !== s.lane;
				if (p ? (Y & f) === f : (r & f) === f) {
					f !== 0 && f === sd && (gf = !0), u !== null && (u = u.next = {
						lane: 0,
						tag: s.tag,
						payload: s.payload,
						callback: null,
						next: null
					});
					e: {
						var m = e, h = s;
						f = t;
						var g = n;
						switch (h.tag) {
							case 1:
								if (typeof (m = h.payload) == "function") {
									d = m.call(g, d, f);
									break e;
								}
								d = m;
								break e;
							case 3: m.flags = m.flags & -65537 | 128;
							case 0:
								if (m = h.payload, (f = typeof m == "function" ? m.call(g, d, f) : m) == null) break e;
								d = w({}, d, f);
								break e;
							case 2: lf = !0;
						}
					}
					(f = s.callback) !== null && (e.flags |= 64, p && (e.flags |= 8192), (p = i.callbacks) === null ? i.callbacks = [f] : p.push(f));
				} else p = {
					lane: f,
					tag: s.tag,
					payload: s.payload,
					callback: s.callback,
					next: null
				}, u === null ? (l = u = p, c = d) : u = u.next = p, o |= f;
				if ((s = s.next) === null) {
					if ((s = i.shared.pending) === null) break;
					p = s, s = p.next, p.next = null, i.lastBaseUpdate = p, i.shared.pending = null;
				}
			} while (1);
			u === null && (c = d), i.baseState = c, i.firstBaseUpdate = l, i.lastBaseUpdate = u, a === null && (i.shared.lanes = 0), r2 |= o, e.lanes = o, e.memoizedState = d;
		}
	}
	function yf(e, t) {
		if (typeof e != "function") throw Error(a(191, e));
		e.call(t);
	}
	function bf(e, t) {
		var n = e.callbacks;
		if (n !== null) for (e.callbacks = null, e = 0; e < n.length; e++) yf(n[e], t);
	}
	var xf = ge(null), Sf = ge(0);
	function Cf(e, t) {
		e = t2, L(Sf, e), L(xf, t), t2 = e | t.baseLanes;
	}
	function wf() {
		L(Sf, t2), L(xf, xf.current);
	}
	function Tf() {
		t2 = Sf.current, _e(xf), _e(Sf);
	}
	var Ef = ge(null), ep = null;
	function tp(e) {
		var t = e.alternate;
		L(op, op.current & 1), L(Ef, e), ep === null && (t === null || xf.current !== null || t.memoizedState !== null) && (ep = e);
	}
	function np(e) {
		L(op, op.current), L(Ef, e), ep === null && (ep = e);
	}
	function rp(e) {
		e.tag === 22 ? (L(op, op.current), L(Ef, e), ep === null && (ep = e)) : ip();
	}
	function ip() {
		L(op, op.current), L(Ef, Ef.current);
	}
	function ap(e) {
		_e(Ef), ep === e && (ep = null), _e(op);
	}
	var op = ge(0);
	function sp(e, t) {
		L(Ef, Ef.current), L(op, t);
	}
	function cp(e) {
		_e(op), _e(Ef), ep === e && (ep = null);
	}
	function lp(e) {
		for (var t = e; t !== null;) {
			if (t.tag === 13) {
				var n = t.memoizedState;
				if (n !== null && ((n = n.dehydrated) === null || E8(n) || ex(n))) return t;
			} else if (t.tag === 19 && t.memoizedProps.revealOrder !== "independent") {
				if (t.flags & 128) return t;
			} else if (t.child !== null) {
				t.child.return = t, t = t.child;
				continue;
			}
			if (t === e) break;
			for (; t.sibling === null;) {
				if (t.return === null || t.return === e) return null;
				t = t.return;
			}
			t.sibling.return = t.return, t = t.sibling;
		}
		return null;
	}
	var up = 0, U = null, W = null, dp = null, fp = !1, pp = !1, mp = !1, hp = 0, gp = 0, _p = null, vp = 0;
	function yp() {
		throw Error(a(321));
	}
	function bp(e, t) {
		if (t === null) return !1;
		for (var n = 0; n < t.length && n < e.length; n++) if (!ds(e[n], t[n])) return !1;
		return !0;
	}
	function xp(e, t, n, r, i, a) {
		return up = a, U = t, t.memoizedState = null, t.updateQueue = null, t.lanes = 0, F.H = e === null || e.memoizedState === null ? dg : fg, mp = !1, a = n(r, i), mp = !1, pp && (a = Cp(t, n, r, i)), Sp(e), a;
	}
	function Sp(e) {
		F.H = ug;
		var t = W !== null && W.next !== null;
		if (up = 0, dp = W = U = null, fp = !1, gp = 0, _p = null, t) throw Error(a(300));
		e === null || n_ || (e = e.dependencies) !== null && yu(e) && (n_ = !0);
	}
	function Cp(e, t, n, r) {
		U = e;
		var i = 0;
		do {
			if (pp && (_p = null), gp = 0, pp = !1, 25 <= i) throw Error(a(301));
			if (i += 1, dp = W = null, e.updateQueue != null) {
				var o = e.updateQueue;
				o.lastEffect = null, o.events = null, o.stores = null, o.memoCache != null && (o.memoCache.index = 0);
			}
			F.H = pg, o = t(n, r);
		} while (pp);
		return o;
	}
	function wp() {
		var e = F.H, t = e.useState()[0];
		return t = typeof t.then == "function" ? im(t) : t, e = e.useState()[0], (W === null ? null : W.memoizedState) !== e && (U.flags |= 1024), t;
	}
	function Tp() {
		var e = hp !== 0;
		return hp = 0, e;
	}
	function Ep(e, t, n) {
		t.updateQueue = e.updateQueue, t.flags &= -2053, e.lanes &= ~n;
	}
	function em(e) {
		if (fp) {
			for (e = e.memoizedState; e !== null;) {
				var t = e.queue;
				t !== null && (t.pending = null), e = e.next;
			}
			fp = !1;
		}
		up = 0, dp = W = U = null, pp = !1, gp = hp = 0, _p = null;
	}
	function tm() {
		var e = {
			memoizedState: null,
			baseState: null,
			baseQueue: null,
			queue: null,
			next: null
		};
		return dp === null ? U.memoizedState = dp = e : dp = dp.next = e, dp;
	}
	function nm() {
		if (W === null) {
			var e = U.alternate;
			e = e === null ? null : e.memoizedState;
		} else e = W.next;
		var t = dp === null ? U.memoizedState : dp.next;
		if (t !== null) dp = t, W = e;
		else {
			if (e === null) throw U.alternate === null ? Error(a(467)) : Error(a(310));
			W = e, e = {
				memoizedState: W.memoizedState,
				baseState: W.baseState,
				baseQueue: W.baseQueue,
				queue: W.queue,
				next: null
			}, dp === null ? U.memoizedState = dp = e : dp = dp.next = e;
		}
		return dp;
	}
	function rm() {
		return {
			lastEffect: null,
			events: null,
			stores: null,
			memoCache: null
		};
	}
	function im(e) {
		var t = gp;
		return gp += 1, _p === null && (_p = []), e = Sd(_p, e, t), t = U, (dp === null ? t.memoizedState : dp.next) === null && (t = t.alternate, F.H = t === null || t.memoizedState === null ? dg : fg), e;
	}
	function am(e) {
		if (typeof e == "object" && e) {
			if (typeof e.then == "function") return im(e);
			if (e.$$typeof === se) return;
			if (e.$$typeof === j) return xu(e);
		}
		throw Error(a(438, String(e)));
	}
	function om(e) {
		var t = null, n = U.updateQueue;
		if (n !== null && (t = n.memoCache), t == null) {
			var r = U.alternate;
			r !== null && (r = r.updateQueue) !== null && (r = r.memoCache) != null && (t = {
				data: r.data.map(function(e) {
					return e.slice();
				}),
				index: 0
			});
		}
		if (t ??= {
			data: [],
			index: 0
		}, n === null && (n = rm(), U.updateQueue = n), n.memoCache = t, (n = t.data[t.index]) === void 0) for (n = t.data[t.index] = Array(e), r = 0; r < e; r++) n[r] = ae;
		return t.index++, n;
	}
	function sm(e, t) {
		return typeof t == "function" ? t(e) : t;
	}
	function cm(e) {
		return lm(nm(), W, e);
	}
	function lm(e, t, n) {
		var r = e.queue;
		if (r === null) throw Error(a(311));
		r.lastRenderedReducer = n;
		var i = e.baseQueue, o = r.pending;
		if (o !== null) {
			if (i !== null) {
				var s = i.next;
				i.next = o.next, o.next = s;
			}
			t.baseQueue = i = o, r.pending = null;
		}
		if (o = e.baseState, i === null) e.memoizedState = o;
		else {
			t = i.next;
			var c = s = null, l = null, u = t, d = !1;
			do {
				var f = u.lane & -536870913;
				if (f === u.lane ? (up & f) === f : (Y & f) === f) {
					var p = u.revertLane;
					if (p === 0) l !== null && (l = l.next = {
						lane: 0,
						revertLane: 0,
						gesture: null,
						action: u.action,
						hasEagerState: u.hasEagerState,
						eagerState: u.eagerState,
						next: null
					}), f === sd && (d = !0);
					else if ((up & p) === p) {
						u = u.next, p === sd && (d = !0);
						continue;
					} else f = {
						lane: 0,
						revertLane: u.revertLane,
						gesture: null,
						action: u.action,
						hasEagerState: u.hasEagerState,
						eagerState: u.eagerState,
						next: null
					}, l === null ? (c = l = f, s = o) : l = l.next = f, U.lanes |= p, r2 |= p;
					f = u.action, mp && n(o, f), o = u.hasEagerState ? u.eagerState : n(o, f);
				} else p = {
					lane: f,
					revertLane: u.revertLane,
					gesture: u.gesture,
					action: u.action,
					hasEagerState: u.hasEagerState,
					eagerState: u.eagerState,
					next: null
				}, l === null ? (c = l = p, s = o) : l = l.next = p, U.lanes |= f, r2 |= f;
				u = u.next;
			} while (u !== null && u !== t);
			if (l === null ? s = o : l.next = c, !ds(o, e.memoizedState) && (n_ = !0, d && (n = cd) !== null)) throw n;
			e.memoizedState = o, e.baseState = s, e.baseQueue = l, r.lastRenderedState = o;
		}
		return i === null && (r.lanes = 0), [e.memoizedState, r.dispatch];
	}
	function um(e) {
		var t = nm(), n = t.queue;
		if (n === null) throw Error(a(311));
		n.lastRenderedReducer = e;
		var r = n.dispatch, i = n.pending, o = t.memoizedState;
		if (i !== null) {
			n.pending = null;
			var s = i = i.next;
			do
				o = e(o, s.action), s = s.next;
			while (s !== i);
			ds(o, t.memoizedState) || (n_ = !0), t.memoizedState = o, t.baseQueue === null && (t.baseState = o), n.lastRenderedState = o;
		}
		return [o, r];
	}
	function dm(e, t, n) {
		var r = U, i = nm(), o = H;
		if (o) {
			if (n === void 0) throw Error(a(407));
			n = n();
		} else n = t();
		var s = !ds((W || i).memoizedState, n);
		if (s && (i.memoizedState = n, n_ = !0), i = i.queue, lh(mm.bind(null, r, i, e), [e]), e = i.getSnapshot !== t || s || dp !== null && !!(dp.memoizedState.tag & 1), ih(e ? 9 : 8, { destroy: void 0 }, pm.bind(null, r, i, n, t), null), e) {
			if (r.flags |= 2048, q === null) throw Error(a(349));
			o || up & 127 || fm(r, t, n);
		}
		return n;
	}
	function fm(e, t, n) {
		e.flags |= 16384, e = {
			getSnapshot: t,
			value: n
		}, (t = U.updateQueue) === null ? (t = rm(), U.updateQueue = t, t.stores = [e]) : (n = t.stores) === null ? t.stores = [e] : n.push(e);
	}
	function pm(e, t, n, r) {
		t.value = n, t.getSnapshot = r, hm(t) && gm(e);
	}
	function mm(e, t, n) {
		return n(function() {
			hm(t) && gm(e);
		});
	}
	function hm(e) {
		var t = e.getSnapshot;
		e = e.value;
		try {
			var n = t();
			return !ds(e, n);
		} catch {
			return !0;
		}
	}
	function gm(e) {
		var t = wc(e, 2);
		t !== null && i4(t, e, 2);
	}
	function _m(e) {
		var t = tm();
		if (typeof e == "function") {
			var n = e;
			if (e = n(), mp) {
				xt(!0);
				try {
					n();
				} finally {
					xt(!1);
				}
			}
		}
		return t.memoizedState = t.baseState = e, t.queue = {
			pending: null,
			lanes: 0,
			dispatch: null,
			lastRenderedReducer: sm,
			lastRenderedState: e
		}, t;
	}
	function vm(e, t, n, r) {
		return e.baseState = n, lm(e, W, typeof r == "function" ? r : sm);
	}
	function ym(e, t, n, r, i) {
		if (sg(e)) throw Error(a(485));
		if ((e = t.action) !== null) {
			var o = {
				payload: i,
				action: e,
				next: null,
				isTransition: !0,
				status: "pending",
				value: null,
				reason: null,
				listeners: [],
				then: function(e) {
					o.listeners.push(e);
				}
			};
			F.T === null ? o.isTransition = !1 : n(!0), r(o), (n = t.pending) === null ? (o.next = t.pending = o, bm(t, o)) : (o.next = n.next, t.pending = n.next = o);
		}
	}
	function bm(e, t) {
		var n = t.action, r = t.payload, i = e.state;
		if (t.isTransition) {
			var a = F.T, o = {};
			o.types = a === null ? null : a.types, F.T = o;
			try {
				var s = n(i, r), c = F.S;
				c !== null && c(o, s), xm(e, t, s);
			} catch (n) {
				Cm(e, t, n);
			} finally {
				a !== null && o.types !== null && (a.types = o.types), F.T = a;
			}
		} else try {
			a = n(i, r), xm(e, t, a);
		} catch (n) {
			Cm(e, t, n);
		}
	}
	function xm(e, t, n) {
		typeof n == "object" && n && typeof n.then == "function" ? n.then(function(n) {
			Sm(e, t, n);
		}, function(n) {
			return Cm(e, t, n);
		}) : Sm(e, t, n);
	}
	function Sm(e, t, n) {
		t.status = "fulfilled", t.value = n, wm(t), e.state = n, (t = e.pending) !== null && ((n = t.next) === t ? e.pending = null : (n = n.next, t.next = n, bm(e, n)));
	}
	function Cm(e, t, n) {
		var r = e.pending;
		if (e.pending = null, r !== null) {
			r = r.next;
			do
				t.status = "rejected", t.reason = n, wm(t), t = t.next;
			while (t !== r);
		}
		e.action = null;
	}
	function wm(e) {
		e = e.listeners;
		for (var t = 0; t < e.length; t++) (0, e[t])();
	}
	function Tm(e, t) {
		return t;
	}
	function Em(e, t) {
		if (H) {
			var n = q.formState;
			if (n !== null) {
				e: {
					var r = U;
					if (H) {
						if (V) {
							t: {
								for (var i = V, a = nu; i.nodeType !== 8;) if (!a || (i = nx(i.nextSibling)) === null) {
									i = null;
									break t;
								}
								a = i.data, i = a === "F!" || a === "F" ? i : null;
							}
							if (i) {
								V = nx(i.nextSibling), r = i.data === "F!";
								break e;
							}
						}
						iu(r);
					}
					r = !1;
				}
				r && (t = n[0]);
			}
		}
		return n = tm(), n.memoizedState = n.baseState = t, r = {
			pending: null,
			lanes: 0,
			dispatch: null,
			lastRenderedReducer: Tm,
			lastRenderedState: t
		}, n.queue = r, n = ig.bind(null, U, r), r.dispatch = n, r = _m(!1), a = og.bind(null, U, !1, r.queue), r = tm(), i = {
			state: t,
			dispatch: null,
			action: e,
			pending: null
		}, r.queue = i, n = ym.bind(null, U, i, a, n), i.dispatch = n, r.memoizedState = e, [
			t,
			n,
			!1
		];
	}
	function eh(e) {
		return th(nm(), W, e);
	}
	function th(e, t, n) {
		if (t = lm(e, t, Tm)[0], e = cm(sm)[0], typeof t == "object" && t && typeof t.then == "function") try {
			var r = im(t);
		} catch (e) {
			throw e === _d ? yd : e;
		}
		else r = t;
		t = nm();
		var i = t.queue, a = i.dispatch;
		return n !== t.memoizedState && (U.flags |= 2048, ih(9, { destroy: void 0 }, nh.bind(null, i, n), null)), [
			r,
			a,
			e
		];
	}
	function nh(e, t) {
		e.action = t;
	}
	function rh(e) {
		var t = nm(), n = W;
		if (n !== null) return th(t, n, e);
		nm(), t = t.memoizedState, n = nm();
		var r = n.queue.dispatch;
		return n.memoizedState = e, [
			t,
			r,
			!1
		];
	}
	function ih(e, t, n, r) {
		return e = {
			tag: e,
			create: n,
			deps: r,
			inst: t,
			next: null
		}, (t = U.updateQueue) === null && (t = rm(), U.updateQueue = t), (n = t.lastEffect) === null ? t.lastEffect = e.next = e : (r = n.next, n.next = e, e.next = r, t.lastEffect = e), e;
	}
	function ah() {
		return nm().memoizedState;
	}
	function oh(e, t, n, r) {
		var i = tm();
		U.flags |= e, i.memoizedState = ih(1 | t, { destroy: void 0 }, n, r === void 0 ? null : r);
	}
	function sh(e, t, n, r) {
		var i = nm();
		r = r === void 0 ? null : r;
		var a = i.memoizedState.inst;
		W !== null && r !== null && bp(r, W.memoizedState.deps) ? i.memoizedState = ih(t, a, n, r) : (U.flags |= e, i.memoizedState = ih(1 | t, a, n, r));
	}
	function ch(e, t) {
		oh(8390656, 8, e, t);
	}
	function lh(e, t) {
		sh(2048, 8, e, t);
	}
	function uh(e) {
		U.flags |= 4;
		var t = U.updateQueue;
		if (t === null) t = rm(), U.updateQueue = t, t.events = [e];
		else {
			var n = t.events;
			n === null ? t.events = [e] : n.push(e);
		}
	}
	function dh(e) {
		var t = nm().memoizedState;
		return uh({
			ref: t,
			nextImpl: e
		}), function() {
			if (K & 2) throw Error(a(440));
			return t.impl.apply(void 0, arguments);
		};
	}
	function fh(e, t) {
		return sh(4, 2, e, t);
	}
	function ph(e, t) {
		return sh(4, 4, e, t);
	}
	function mh(e, t) {
		if (typeof t == "function") {
			e = e();
			var n = t(e);
			return function() {
				typeof n == "function" ? n() : t(null);
			};
		}
		if (t != null) return e = e(), t.current = e, function() {
			t.current = null;
		};
	}
	function hh(e, t, n) {
		n = n == null ? null : n.concat([e]), sh(4, 4, mh.bind(null, t, e), n);
	}
	function gh() {}
	function _h(e, t) {
		var n = nm();
		t = t === void 0 ? null : t;
		var r = n.memoizedState;
		return t !== null && bp(t, r[1]) ? r[0] : (n.memoizedState = [e, t], e);
	}
	function vh(e, t) {
		var n = nm();
		t = t === void 0 ? null : t;
		var r = n.memoizedState;
		if (t !== null && bp(t, r[1])) return r[0];
		if (r = e(), mp) {
			xt(!0);
			try {
				e();
			} finally {
				xt(!1);
			}
		}
		return n.memoizedState = [r, t], r;
	}
	function yh(e, t, n) {
		return n === void 0 || up & 0x40000000 && !(Y & 261930) ? e.memoizedState = t : (e.memoizedState = n, e = n4(), U.lanes |= e, r2 |= e, n);
	}
	function bh(e, t, n, r) {
		return ds(n, t) ? n : xf.current === null ? !(up & 106) || up & 0x40000000 && !(Y & 261930) ? (n_ = !0, e.memoizedState = n) : (e = n4(), U.lanes |= e, r2 |= e, t) : (e = yh(e, n, r), ds(e, t) || (n_ = !0), e);
	}
	function xh(e, t, n, r, i) {
		var a = I.p;
		I.p = a !== 0 && 8 > a ? a : 8;
		var o = F.T, s = {};
		s.types = o === null ? null : o.types, F.T = s, og(e, !1, t, n);
		try {
			var c = i(), l = F.S;
			l !== null && l(s, c), typeof c == "object" && c && typeof c.then == "function" ? ag(e, t, dd(c, r), t4(e)) : ag(e, t, r, t4(e));
		} catch (n) {
			ag(e, t, {
				then: function() {},
				status: "rejected",
				reason: n
			}, t4());
		} finally {
			I.p = a, o !== null && s.types !== null && (o.types = s.types), F.T = o;
		}
	}
	function Sh() {}
	function Ch(e, t, n, r) {
		if (e.tag !== 5) throw Error(a(476));
		xh(e, wh(e).queue, t, pe, n === null ? Sh : function() {
			return Th(e), n(r);
		});
	}
	function wh(e) {
		var t = e.memoizedState;
		if (t !== null) return t;
		t = {
			memoizedState: pe,
			baseState: pe,
			baseQueue: null,
			queue: {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: sm,
				lastRenderedState: pe
			},
			next: null
		};
		var n = {};
		return t.next = {
			memoizedState: n,
			baseState: n,
			baseQueue: null,
			queue: {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: sm,
				lastRenderedState: n
			},
			next: null
		}, e.memoizedState = t, (e = e.alternate) !== null && (e.memoizedState = t), t;
	}
	function Th(e) {
		var t = wh(e);
		t.next === null && (t = e.alternate.memoizedState), ag(e, t.next.queue, {}, t4());
	}
	function Eh() {
		return xu(_5);
	}
	function eg() {
		return nm().memoizedState;
	}
	function tg() {
		return nm().memoizedState;
	}
	function ng(e) {
		for (var t = e.return; t !== null;) {
			switch (t.tag) {
				case 24:
				case 3:
					var n = t4();
					e = ff(n);
					var r = pf(t, e, n);
					r !== null && (i4(r, t, n), mf(r, t, n)), t = { cache: td() }, e.payload = t;
					return;
			}
			t = t.return;
		}
	}
	function rg(e, t, n) {
		var r = t4();
		n = {
			lane: r,
			revertLane: 0,
			gesture: null,
			action: n,
			hasEagerState: !1,
			eagerState: null,
			next: null
		}, sg(e) ? cg(t, n) : (n = Cc(e, t, n, r)) !== null && (i4(n, e, r), lg(n, t, r));
	}
	function ig(e, t, n) {
		ag(e, t, n, t4());
	}
	function ag(e, t, n, r) {
		var i = {
			lane: r,
			revertLane: 0,
			gesture: null,
			action: n,
			hasEagerState: !1,
			eagerState: null,
			next: null
		};
		if (sg(e)) cg(t, i);
		else {
			var a = e.alternate;
			if (e.lanes === 0 && (a === null || a.lanes === 0) && (a = t.lastRenderedReducer) !== null) try {
				var o = t.lastRenderedState, s = a(o, n);
				if (i.hasEagerState = !0, i.eagerState = s, ds(s, o)) return Sc(e, t, i, 0), q === null && xc(), !1;
			} catch {}
			if ((n = Cc(e, t, i, r)) !== null) return i4(n, e, r), lg(n, t, r), !0;
		}
		return !1;
	}
	function og(e, t, n, r) {
		if (r = {
			lane: 2,
			revertLane: t6(),
			gesture: null,
			action: r,
			hasEagerState: !1,
			eagerState: null,
			next: null
		}, sg(e)) {
			if (t) throw Error(a(479));
		} else (t = Cc(e, n, r, 2)) !== null && i4(t, e, 2);
	}
	function sg(e) {
		var t = e.alternate;
		return e === U || t !== null && t === U;
	}
	function cg(e, t) {
		pp = fp = !0;
		var n = e.pending;
		n === null ? t.next = t : (t.next = n.next, n.next = t), e.pending = t;
	}
	function lg(e, t, n) {
		if (n & 4194048) {
			var r = t.lanes;
			r &= e.pendingLanes, n |= r, t.lanes = n, dn(e, n);
		}
	}
	var ug = {
		readContext: xu,
		use: am,
		useCallback: yp,
		useContext: yp,
		useEffect: yp,
		useImperativeHandle: yp,
		useLayoutEffect: yp,
		useInsertionEffect: yp,
		useMemo: yp,
		useReducer: yp,
		useRef: yp,
		useState: yp,
		useDebugValue: yp,
		useDeferredValue: yp,
		useTransition: yp,
		useSyncExternalStore: yp,
		useId: yp,
		useHostTransitionStatus: yp,
		useFormState: yp,
		useActionState: yp,
		useOptimistic: yp,
		useMemoCache: yp,
		useCacheRefresh: yp,
		useEffectEvent: yp
	}, dg = {
		readContext: xu,
		use: am,
		useCallback: function(e, t) {
			return tm().memoizedState = [e, t === void 0 ? null : t], e;
		},
		useContext: xu,
		useEffect: ch,
		useImperativeHandle: function(e, t, n) {
			n = n == null ? null : n.concat([e]), oh(4194308, 4, mh.bind(null, t, e), n);
		},
		useLayoutEffect: function(e, t) {
			return oh(4194308, 4, e, t);
		},
		useInsertionEffect: function(e, t) {
			oh(4, 2, e, t);
		},
		useMemo: function(e, t) {
			var n = tm();
			t = t === void 0 ? null : t;
			var r = e();
			if (mp) {
				xt(!0);
				try {
					e();
				} finally {
					xt(!1);
				}
			}
			return n.memoizedState = [r, t], r;
		},
		useReducer: function(e, t, n) {
			var r = tm();
			if (n !== void 0) {
				var i = n(t);
				if (mp) {
					xt(!0);
					try {
						n(t);
					} finally {
						xt(!1);
					}
				}
			} else i = t;
			return r.memoizedState = r.baseState = i, e = {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: e,
				lastRenderedState: i
			}, r.queue = e, e = e.dispatch = rg.bind(null, U, e), [r.memoizedState, e];
		},
		useRef: function(e) {
			var t = tm();
			return e = { current: e }, t.memoizedState = e;
		},
		useState: function(e) {
			e = _m(e);
			var t = e.queue, n = ig.bind(null, U, t);
			return t.dispatch = n, [e.memoizedState, n];
		},
		useDebugValue: gh,
		useDeferredValue: function(e, t) {
			return yh(tm(), e, t);
		},
		useTransition: function() {
			var e = _m(!1);
			return e = xh.bind(null, U, e.queue, !0, !1), tm().memoizedState = e, [!1, e];
		},
		useSyncExternalStore: function(e, t, n) {
			var r = U, i = tm();
			if (H) {
				if (n === void 0) throw Error(a(407));
				n = n();
			} else {
				if (n = t(), q === null) throw Error(a(349));
				Y & 127 || fm(r, t, n);
			}
			i.memoizedState = n;
			var o = {
				value: n,
				getSnapshot: t
			};
			return i.queue = o, ch(mm.bind(null, r, o, e), [e]), r.flags |= 2048, ih(9, { destroy: void 0 }, pm.bind(null, r, o, n, t), null), n;
		},
		useId: function() {
			var e = tm(), t = q.identifierPrefix;
			if (H) {
				var n = xl, r = bl;
				n = (r & ~(1 << 32 - St(r) - 1)).toString(32) + n, t = "_" + t + "R_" + n, n = hp++, 0 < n && (t += "H" + n.toString(32)), t += "_";
			} else n = vp++, t = "_" + t + "r_" + n.toString(32) + "_";
			return e.memoizedState = t;
		},
		useHostTransitionStatus: Eh,
		useFormState: Em,
		useActionState: Em,
		useOptimistic: function(e) {
			var t = tm();
			t.memoizedState = t.baseState = e;
			var n = {
				pending: null,
				lanes: 0,
				dispatch: null,
				lastRenderedReducer: null,
				lastRenderedState: null
			};
			return t.queue = n, t = og.bind(null, U, !0, n), n.dispatch = t, [e, t];
		},
		useMemoCache: om,
		useCacheRefresh: function() {
			return tm().memoizedState = ng.bind(null, U);
		},
		useEffectEvent: function(e) {
			var t = tm(), n = { impl: e };
			return t.memoizedState = n, function() {
				if (K & 2) throw Error(a(440));
				return n.impl.apply(void 0, arguments);
			};
		}
	}, fg = {
		readContext: xu,
		use: am,
		useCallback: _h,
		useContext: xu,
		useEffect: lh,
		useImperativeHandle: hh,
		useInsertionEffect: fh,
		useLayoutEffect: ph,
		useMemo: vh,
		useReducer: cm,
		useRef: ah,
		useState: function() {
			return cm(sm);
		},
		useDebugValue: gh,
		useDeferredValue: function(e, t) {
			return bh(nm(), W.memoizedState, e, t);
		},
		useTransition: function() {
			var e = cm(sm)[0], t = nm().memoizedState;
			return [typeof e == "boolean" ? e : im(e), t];
		},
		useSyncExternalStore: dm,
		useId: eg,
		useHostTransitionStatus: Eh,
		useFormState: eh,
		useActionState: eh,
		useOptimistic: function(e, t) {
			return vm(nm(), W, e, t);
		},
		useMemoCache: om,
		useCacheRefresh: tg,
		useEffectEvent: dh
	}, pg = {
		readContext: xu,
		use: am,
		useCallback: _h,
		useContext: xu,
		useEffect: lh,
		useImperativeHandle: hh,
		useInsertionEffect: fh,
		useLayoutEffect: ph,
		useMemo: vh,
		useReducer: um,
		useRef: ah,
		useState: function() {
			return um(sm);
		},
		useDebugValue: gh,
		useDeferredValue: function(e, t) {
			var n = nm();
			return W === null ? yh(n, e, t) : bh(n, W.memoizedState, e, t);
		},
		useTransition: function() {
			var e = um(sm)[0], t = nm().memoizedState;
			return [typeof e == "boolean" ? e : im(e), t];
		},
		useSyncExternalStore: dm,
		useId: eg,
		useHostTransitionStatus: Eh,
		useFormState: rh,
		useActionState: rh,
		useOptimistic: function(e, t) {
			var n = nm();
			return W === null ? (n.baseState = e, [e, n.queue.dispatch]) : vm(n, W, e, t);
		},
		useMemoCache: om,
		useCacheRefresh: tg,
		useEffectEvent: dh
	};
	function mg(e, t, n, r) {
		t = e.memoizedState, n = n(r, t), n = n == null ? t : w({}, t, n), e.memoizedState = n, e.lanes === 0 && (e.updateQueue.baseState = n);
	}
	var hg = {
		enqueueSetState: function(e, t, n) {
			e = e._reactInternals;
			var r = t4(), i = ff(r);
			i.payload = t, n != null && (i.callback = n), (t = pf(e, i, r)) !== null && (i4(t, e, r), mf(t, e, r));
		},
		enqueueReplaceState: function(e, t, n) {
			e = e._reactInternals;
			var r = t4(), i = ff(r);
			i.tag = 1, i.payload = t, n != null && (i.callback = n), (t = pf(e, i, r)) !== null && (i4(t, e, r), mf(t, e, r));
		},
		enqueueForceUpdate: function(e, t) {
			e = e._reactInternals;
			var n = t4(), r = ff(n);
			r.tag = 2, t != null && (r.callback = t), (t = pf(e, r, n)) !== null && (i4(t, e, n), mf(t, e, n));
		}
	};
	function gg(e, t, n, r, i, a, o) {
		return typeof (e = e.stateNode).shouldComponentUpdate == "function" ? e.shouldComponentUpdate(r, a, o) : t.prototype && t.prototype.isPureReactComponent ? !fs(n, r) || !fs(i, a) : !0;
	}
	function _g(e, t, n, r) {
		e = t.state, typeof t.componentWillReceiveProps == "function" && t.componentWillReceiveProps(n, r), typeof t.UNSAFE_componentWillReceiveProps == "function" && t.UNSAFE_componentWillReceiveProps(n, r), t.state !== e && hg.enqueueReplaceState(t, t.state, null);
	}
	function vg(e, t) {
		var n = t;
		if ("ref" in t) for (var r in n = {}, t) r !== "ref" && (n[r] = t[r]);
		if (e = e.defaultProps) for (var i in n === t && (n = w({}, n)), e) n[i] === void 0 && (n[i] = e[i]);
		return n;
	}
	function yg(e) {
		_c(e);
	}
	function bg(e) {
		console.error(e);
	}
	function xg(e) {
		_c(e);
	}
	function Sg(e, t) {
		try {
			(0, e.onUncaughtError)(t.value, { componentStack: t.stack });
		} catch (e) {
			setTimeout(function() {
				throw e;
			});
		}
	}
	function Cg(e, t, n) {
		try {
			(0, e.onCaughtError)(n.value, {
				componentStack: n.stack,
				errorBoundary: t.tag === 1 ? t.stateNode : null
			});
		} catch (e) {
			setTimeout(function() {
				throw e;
			});
		}
	}
	function wg(e, t, n) {
		return n = ff(n), n.tag = 3, n.payload = { element: null }, n.callback = function() {
			Sg(e, t);
		}, n;
	}
	function Tg(e) {
		return e = ff(e), e.tag = 3, e;
	}
	function Eg(e, t, n, r) {
		var i = n.type.getDerivedStateFromError;
		if (typeof i == "function") {
			var a = r.value;
			e.payload = function() {
				return i(a);
			}, e.callback = function() {
				Cg(t, n, r);
			};
		}
		var o = n.stateNode;
		o !== null && typeof o.componentDidCatch == "function" && (e.callback = function() {
			Cg(t, n, r), typeof i != "function" && (h2 === null ? h2 = /* @__PURE__ */ new Set([this]) : h2.add(this));
			var e = r.stack;
			this.componentDidCatch(r.value, { componentStack: e === null ? "" : e });
		});
	}
	function e_(e, t, n, r, i) {
		if (n.flags |= 32768, typeof r == "object" && r && typeof r.then == "function") {
			if ((t = n.alternate) !== null && vu(t, n, i, !0), (n = Ef.current) !== null) {
				switch (n.tag) {
					case 31:
					case 13:
					case 19: return ep === null ? g4() : n.alternate === null && n2 === 0 && (n2 = 3), n.flags &= -257, n.flags |= 65536, n.lanes = i, r === bd ? n.flags |= 16384 : ((t = n.updateQueue) === null ? n.updateQueue = /* @__PURE__ */ new Set([r]) : t.add(r), u3(e, r, i)), !1;
					case 22: return n.flags |= 65536, r === bd ? n.flags |= 16384 : ((t = n.updateQueue) === null ? (t = {
						transitions: null,
						markerInstances: null,
						retryQueue: /* @__PURE__ */ new Set([r])
					}, n.updateQueue = t) : (n = t.retryQueue) === null ? t.retryQueue = /* @__PURE__ */ new Set([r]) : n.add(r), u3(e, r, i)), !1;
				}
				throw Error(a(435, n.tag));
			}
			return u3(e, r, i), g4(), !1;
		}
		if (H) return (t = Ef.current) === null ? (r !== ru && (t = Error(a(423), { cause: r }), uu(fl(t, n))), e = e.current.alternate, e.flags |= 65536, i &= -i, e.lanes |= i, r = fl(r, n), i = wg(e.stateNode, r, i), hf(e, i), n2 !== 4 && (n2 = 2)) : (!(t.flags & 65536) && (t.flags |= 256), t.flags |= 65536, t.lanes = i, r !== ru && (e = Error(a(422), { cause: r }), uu(fl(e, n)))), !1;
		var o = Error(a(520), { cause: r });
		if (o = fl(o, n), c2 === null ? c2 = [o] : c2.push(o), n2 !== 4 && (n2 = 2), t === null) return !0;
		r = fl(r, n), n = t;
		do {
			switch (n.tag) {
				case 3: return n.flags |= 65536, e = i & -i, n.lanes |= e, e = wg(n.stateNode, r, e), hf(n, e), !1;
				case 1:
					if (t = n.type, o = n.stateNode, !(n.flags & 128) && (typeof t.getDerivedStateFromError == "function" || o !== null && typeof o.componentDidCatch == "function" && (h2 === null || !h2.has(o)))) return n.flags |= 65536, i &= -i, n.lanes |= i, i = Tg(i), Eg(i, e, n, r), hf(n, i), !1;
					break;
				case 22: if (n.memoizedState !== null) return n.flags |= 65536, !1;
			}
			n = n.return;
		} while (n !== null);
		return !1;
	}
	var t_ = Error(a(461)), n_ = !1;
	function r_(e, t, n, r) {
		t.child = e === null ? cf(t, null, n, r) : sf(t, e.child, n, r);
	}
	function i_(e, t, n, r, i) {
		n = n.render;
		var a = t.ref;
		if ("ref" in r) {
			var o = {};
			for (var s in r) s !== "ref" && (o[s] = r[s]);
		} else o = r;
		return bu(t), r = xp(e, t, n, o, a, i), s = Tp(), e !== null && !n_ ? (Ep(e, t, i), a1(e, t, i)) : (H && s && wl(t), t.flags |= 1, r_(e, t, r, i), t.child);
	}
	function a_(e, t, n, r, i) {
		if (e === null) {
			var a = n.type;
			return typeof a == "function" && !rl(a) && a.defaultProps === void 0 && n.compare === null ? (t.tag = 15, t.type = a, o_(e, t, a, r, i)) : (e = ol(n.type, null, r, t, t.mode, i), e.ref = t.ref, e.return = t, t.child = e);
		}
		if (a = e.child, !o1(e, i)) {
			var o = a.memoizedProps;
			if (n = n.compare, n = n === null ? fs : n, n(o, r) && e.ref === t.ref) return a1(e, t, i);
		}
		return t.flags |= 1, e = il(a, r), e.ref = t.ref, e.return = t, t.child = e;
	}
	function o_(e, t, n, r, i) {
		if (e !== null) {
			var a = e.memoizedProps;
			if (fs(a, r) && e.ref === t.ref) {
				if (n_ = !1, t.pendingProps = r = a, o1(e, i)) e.flags & 131072 && (n_ = !0);
				else return t.lanes = e.lanes, a1(e, t, i);
			}
		}
		return m_(e, t, n, r, i);
	}
	function s_(e, t, n, r) {
		var i = r.children, a = e === null ? null : e.memoizedState;
		if (e === null && t.stateNode === null && (t.stateNode = {
			_visibility: 1,
			_pendingMarkers: null,
			_retryCache: null,
			_transitions: null
		}), r.mode === "hidden") {
			if (t.flags & 128) {
				if (a = a === null ? n : a.baseLanes | n, e !== null) {
					for (r = t.child = e.child, i = 0; r !== null;) i = i | r.lanes | r.childLanes, r = r.sibling;
					r = i & ~a;
				} else r = 0, t.child = null;
				return l_(e, t, a, n, r);
			}
			if (n & 536870912) t.memoizedState = {
				baseLanes: 0,
				cachePool: null
			}, e !== null && hd(t, a === null ? null : a.cachePool), a === null ? wf() : Cf(t, a), rp(t);
			else return r = t.lanes = 536870912, l_(e, t, a === null ? n : a.baseLanes | n, n, r);
		} else a === null ? (e !== null && hd(t, null), wf(), ip()) : (hd(t, a.cachePool), Cf(t, a), ip(), t.memoizedState = null);
		return r_(e, t, i, n), t.child;
	}
	function c_(e, t) {
		return e !== null && e.tag === 22 || t.stateNode !== null || (t.stateNode = {
			_visibility: 1,
			_pendingMarkers: null,
			_retryCache: null,
			_transitions: null
		}), t.sibling;
	}
	function l_(e, t, n, r, i) {
		var a = md();
		return a = a === null ? null : {
			parent: ed._currentValue,
			pool: a
		}, t.memoizedState = {
			baseLanes: n,
			cachePool: a
		}, e !== null && hd(t, null), wf(), rp(t), e !== null && vu(e, t, r, !0), t.childLanes = i, null;
	}
	function u_(e, t) {
		return t = C_({
			mode: t.mode,
			children: t.children
		}, e.mode), t.ref = e.ref, e.child = t, t.return = e, t;
	}
	function d_(e, t, n) {
		return sf(t, e.child, null, n), e = u_(t, t.pendingProps), e.flags |= 2, ap(t), t.memoizedState = null, e;
	}
	function f_(e, t, n) {
		var r = t.pendingProps, i = !!(t.flags & 128);
		if (t.flags &= -129, e === null) {
			if (H) {
				if (r.mode === "hidden") return e = u_(t, r), t.lanes = 536870912, e.memoizedState = {
					baseLanes: 0,
					cachePool: null
				}, c_(null, e);
				if (np(t), (e = V) ? (e = T8(e, nu), (e = e !== null && e.data === "&" ? e : null) !== null && (t.memoizedState = {
					dehydrated: e,
					treeContext: yl === null ? null : {
						id: bl,
						overflow: xl
					},
					retryLane: 536870912,
					hydrationErrors: null
				}, n = ll(e), n.return = t, t.child = n, eu = t, V = null)) : e = null, e === null) throw iu(t);
				return t.lanes = 536870912, null;
			}
			return u_(t, r);
		}
		var o = e.memoizedState;
		if (o !== null) {
			var s = o.dehydrated;
			if (np(t), i) {
				if (t.flags & 256) t.flags &= -257, t = d_(e, t, n);
				else if (t.memoizedState !== null) t.child = e.child, t.flags |= 128, t = null;
				else throw Error(a(558));
			} else if (n_ || vu(e, t, n, !1), i = (n & e.childLanes) !== 0, n_ || i) {
				if (xf.current === null) {
					if ((r = q) !== null && (s = fn(r, n)) !== 0 && s !== o.retryLane) throw o.retryLane = s, wc(e, s), i4(r, e, s), t_;
					g4();
				}
				t = d_(e, t, n);
			} else e = o.treeContext, V = nx(s.nextSibling), eu = t, H = !0, tu = null, nu = !1, e !== null && El(t, e), t = u_(t, r), t.flags |= 0x8001000;
			return t;
		}
		return e = il(e.child, {
			mode: r.mode,
			children: r.children
		}), e.ref = t.ref, t.child = e, e.return = t, e;
	}
	function p_(e, t) {
		var n = t.ref;
		if (n === null) e !== null && e.ref !== null && (t.flags |= 4194816);
		else {
			if (typeof n != "function" && typeof n != "object") throw Error(a(284));
			(e === null || e.ref !== n) && (t.flags |= 4194816);
		}
	}
	function m_(e, t, n, r, i) {
		return bu(t), n = xp(e, t, n, r, void 0, i), r = Tp(), e !== null && !n_ ? (Ep(e, t, i), a1(e, t, i)) : (H && r && wl(t), t.flags |= 1, r_(e, t, n, i), t.child);
	}
	function h_(e, t, n, r, i, a) {
		return bu(t), t.updateQueue = null, n = Cp(t, r, n, i), Sp(e), r = Tp(), e !== null && !n_ ? (Ep(e, t, a), a1(e, t, a)) : (H && r && wl(t), t.flags |= 1, r_(e, t, n, a), t.child);
	}
	function g_(e, t, n, r, i) {
		if (bu(t), t.stateNode === null) {
			var a = el, o = n.contextType;
			typeof o == "object" && o && (a = xu(o)), a = new n(r, a), t.memoizedState = a.state !== null && a.state !== void 0 ? a.state : null, a.updater = hg, t.stateNode = a, a._reactInternals = t, a = t.stateNode, a.props = r, a.state = t.memoizedState, a.refs = {}, uf(t), o = n.contextType, a.context = typeof o == "object" && o ? xu(o) : el, a.state = t.memoizedState, typeof (o = n.getDerivedStateFromProps) == "function" && (mg(t, n, o, r), a.state = t.memoizedState), typeof n.getDerivedStateFromProps == "function" || typeof a.getSnapshotBeforeUpdate == "function" || typeof a.UNSAFE_componentWillMount != "function" && typeof a.componentWillMount != "function" || (o = a.state, typeof a.componentWillMount == "function" && a.componentWillMount(), typeof a.UNSAFE_componentWillMount == "function" && a.UNSAFE_componentWillMount(), o !== a.state && hg.enqueueReplaceState(a, a.state, null), vf(t, r, a, i), _f(), a.state = t.memoizedState), typeof a.componentDidMount == "function" && (t.flags |= 4194308), r = !0;
		} else if (e === null) {
			a = t.stateNode;
			var s = t.memoizedProps, c = vg(n, s);
			a.props = c;
			var l = a.context, u = n.contextType;
			o = el, typeof u == "object" && u && (o = xu(u));
			var d = n.getDerivedStateFromProps;
			u = typeof d == "function" || typeof a.getSnapshotBeforeUpdate == "function", s = t.pendingProps !== s, u || typeof a.UNSAFE_componentWillReceiveProps != "function" && typeof a.componentWillReceiveProps != "function" || (s || l !== o) && _g(t, a, r, o), lf = !1;
			var f = t.memoizedState;
			a.state = f, vf(t, r, a, i), _f(), l = t.memoizedState, s || f !== l || lf ? (typeof d == "function" && (mg(t, n, d, r), l = t.memoizedState), (c = lf || gg(t, n, c, r, f, l, o)) ? (u || typeof a.UNSAFE_componentWillMount != "function" && typeof a.componentWillMount != "function" || (typeof a.componentWillMount == "function" && a.componentWillMount(), typeof a.UNSAFE_componentWillMount == "function" && a.UNSAFE_componentWillMount()), typeof a.componentDidMount == "function" && (t.flags |= 4194308)) : (typeof a.componentDidMount == "function" && (t.flags |= 4194308), t.memoizedProps = r, t.memoizedState = l), a.props = r, a.state = l, a.context = o, r = c) : (typeof a.componentDidMount == "function" && (t.flags |= 4194308), r = !1);
		} else {
			a = t.stateNode, df(e, t), o = t.memoizedProps, u = vg(n, o), a.props = u, d = t.pendingProps, f = a.context, l = n.contextType, c = el, typeof l == "object" && l && (c = xu(l)), s = n.getDerivedStateFromProps, (l = typeof s == "function" || typeof a.getSnapshotBeforeUpdate == "function") || typeof a.UNSAFE_componentWillReceiveProps != "function" && typeof a.componentWillReceiveProps != "function" || (o !== d || f !== c) && _g(t, a, r, c), lf = !1, f = t.memoizedState, a.state = f, vf(t, r, a, i), _f();
			var p = t.memoizedState;
			o !== d || f !== p || lf || e !== null && e.dependencies !== null && yu(e.dependencies) ? (typeof s == "function" && (mg(t, n, s, r), p = t.memoizedState), (u = lf || gg(t, n, u, r, f, p, c) || e !== null && e.dependencies !== null && yu(e.dependencies)) ? (l || typeof a.UNSAFE_componentWillUpdate != "function" && typeof a.componentWillUpdate != "function" || (typeof a.componentWillUpdate == "function" && a.componentWillUpdate(r, p, c), typeof a.UNSAFE_componentWillUpdate == "function" && a.UNSAFE_componentWillUpdate(r, p, c)), typeof a.componentDidUpdate == "function" && (t.flags |= 4), typeof a.getSnapshotBeforeUpdate == "function" && (t.flags |= 1024)) : (typeof a.componentDidUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 4), typeof a.getSnapshotBeforeUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 1024), t.memoizedProps = r, t.memoizedState = p), a.props = r, a.state = p, a.context = c, r = u) : (typeof a.componentDidUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 4), typeof a.getSnapshotBeforeUpdate != "function" || o === e.memoizedProps && f === e.memoizedState || (t.flags |= 1024), r = !1);
		}
		return a = r, p_(e, t), r = !!(t.flags & 128), a || r ? (a = t.stateNode, n = r && typeof n.getDerivedStateFromError != "function" ? null : a.render(), t.flags |= 1, e !== null && r ? (t.child = sf(t, e.child, null, i), t.child = sf(t, null, n, i)) : r_(e, t, n, i), t.memoizedState = a.state, e = t.child) : e = a1(e, t, i), e;
	}
	function __(e, t, n, r) {
		return cu(), t.flags |= 256, r_(e, t, n, r), t.child;
	}
	var v_ = {
		dehydrated: null,
		treeContext: null,
		retryLane: 0,
		hydrationErrors: null
	};
	function y_(e) {
		return {
			baseLanes: e,
			cachePool: gd()
		};
	}
	function b_(e, t, n) {
		return e = e === null ? 0 : e.childLanes & ~n, t && (e |= o2), e;
	}
	function x_(e, t, n) {
		var r = t.pendingProps, i = !1, a = !!(t.flags & 128), o;
		if ((o = a) || (o = e !== null && e.memoizedState === null ? !1 : !!(op.current & 2)), o && (i = !0, t.flags &= -129), o = !!(t.flags & 32), t.flags &= -33, e === null) {
			if (H) {
				if (i ? tp(t) : ip(), (e = V) ? (e = T8(e, nu), (e = e !== null && e.data !== "&" ? e : null) !== null && (t.memoizedState = {
					dehydrated: e,
					treeContext: yl === null ? null : {
						id: bl,
						overflow: xl
					},
					retryLane: 536870912,
					hydrationErrors: null
				}, n = ll(e), n.return = t, t.child = n, eu = t, V = null)) : e = null, e === null) throw iu(t);
				return t.lanes = ex(e) ? 32 : 536870912, null;
			}
			return a = r.children, r = r.fallback, i ? (ip(), i = t.mode, a = C_({
				mode: "hidden",
				children: a
			}, i), r = sl(r, i, n, null), a.return = t, r.return = t, a.sibling = r, t.child = a, r = t.child, r.memoizedState = y_(n), r.childLanes = b_(e, o, n), t.memoizedState = v_, c_(null, r)) : (tp(t), S_(t, a));
		}
		var s = e.memoizedState;
		if (s !== null) {
			var c = s.dehydrated;
			if (c !== null) return T_(e, t, a, o, r, c, s, n);
		}
		return i ? (ip(), i = r.fallback, a = t.mode, s = e.child, c = s.sibling, r = il(s, {
			mode: "hidden",
			children: r.children
		}), r.subtreeFlags = s.subtreeFlags & 0x47f00000, c === null ? (i = sl(i, a, n, null), i.flags |= 2) : i = il(c, i), i.return = t, r.return = t, r.sibling = i, t.child = r, c_(null, r), r = t.child, (i = e.child.memoizedState) === null ? i = y_(n) : ((a = i.cachePool) === null ? a = gd() : (s = ed._currentValue, a = a.parent === s ? a : {
			parent: s,
			pool: s
		}), i = {
			baseLanes: i.baseLanes | n,
			cachePool: a
		}), r.memoizedState = i, r.childLanes = b_(e, o, n), t.memoizedState = v_, c_(e.child, r)) : (tp(t), n = e.child, e = n.sibling, n = il(n, {
			mode: "visible",
			children: r.children
		}), n.return = t, n.sibling = null, e !== null && ((o = t.deletions) === null ? (t.deletions = [e], t.flags |= 16) : o.push(e)), t.child = n, t.memoizedState = null, n);
	}
	function S_(e, t) {
		return t = C_({
			mode: "visible",
			children: t
		}, e.mode), t.return = e, e.child = t;
	}
	function C_(e, t) {
		return e = nl(22, e, null, t), e.lanes = 0, e;
	}
	function w_(e, t, n) {
		return sf(t, e.child, null, n), e = S_(t, t.pendingProps.children), e.flags |= 2, t.memoizedState = null, e;
	}
	function T_(e, t, n, r, i, o, s, c) {
		if (n) return t.flags & 256 ? (tp(t), t.flags &= -257, w_(e, t, c)) : t.memoizedState === null ? (ip(), o = i.fallback, s = t.mode, i = C_({
			mode: "visible",
			children: i.children
		}, s), o = sl(o, s, c, null), o.flags |= 2, i.return = t, o.return = t, i.sibling = o, t.child = i, sf(t, e.child, null, c), i = t.child, i.memoizedState = y_(c), i.childLanes = b_(e, r, c), t.memoizedState = v_, c_(null, i)) : (ip(), t.child = e.child, t.flags |= 128, null);
		if (tp(t), ex(o)) {
			if (r = o.nextSibling && o.nextSibling.dataset) var l = r.dgst;
			return (r = l) !== "" && (i = Error(a(419)), i.stack = "", i.digest = r, uu({
				value: i,
				source: null,
				stack: null
			})), w_(e, t, c);
		}
		if (n_ || vu(e, t, c, !1), r = (c & e.childLanes) !== 0, n_ || r) {
			if (xf.current !== null) return w_(e, t, c);
			if ((r = q) !== null && (i = fn(r, c)) !== 0 && i !== s.retryLane) throw s.retryLane = i, wc(e, i), i4(r, e, i), t_;
			return E8(o) || g4(), w_(e, t, c);
		}
		return E8(o) ? (t.flags |= 192, t.child = e.child, null) : (e = s.treeContext, V = nx(o.nextSibling), eu = t, H = !0, tu = null, nu = !1, e !== null && El(t, e), t = S_(t, i.children), t.flags |= 0x8001000, t);
	}
	function E_(e, t, n) {
		e.lanes |= t;
		var r = e.alternate;
		r !== null && (r.lanes |= t), gu(e.return, t, n);
	}
	function e1(e) {
		for (var t = null; e !== null;) {
			var n = e.alternate;
			n !== null && lp(n) === null && (t = e), e = e.sibling;
		}
		return t;
	}
	function t1(e, t, n, r, i, a) {
		var o = e.memoizedState;
		o === null ? e.memoizedState = {
			isBackwards: t,
			rendering: null,
			renderingStartTime: 0,
			last: r,
			tail: n,
			tailMode: i,
			treeForkCount: a
		} : (o.isBackwards = t, o.rendering = null, o.renderingStartTime = 0, o.last = r, o.tail = n, o.tailMode = i, o.treeForkCount = a);
	}
	function n1(e) {
		var t = e.child;
		for (e.child = null; t !== null;) {
			var n = t.sibling;
			t.sibling = e.child, e.child = t, t = n;
		}
	}
	function r1(e, t, n) {
		var r = t.pendingProps, i = r.revealOrder, a = r.tail;
		r = r.children;
		var o = op.current;
		if (t.flags & 128) return sp(t, o), null;
		var s = !!(o & 2);
		if (s ? (o = o & 1 | 2, t.flags |= 128) : o &= 1, sp(t, o), i === "backwards" && e !== null ? (n1(e), r_(e, t, r, n), n1(e)) : r_(e, t, r, n), r = H ? gl : 0, !s && e !== null && e.flags & 128) e: for (e = t.child; e !== null;) {
			if (e.tag === 13) e.memoizedState !== null && E_(e, n, t);
			else if (e.tag === 19) E_(e, n, t);
			else if (e.child !== null) {
				e.child.return = e, e = e.child;
				continue;
			}
			if (e === t) break;
			for (; e.sibling === null;) {
				if (e.return === null || e.return === t) break e;
				e = e.return;
			}
			e.sibling.return = e.return, e = e.sibling;
		}
		switch (i) {
			case "backwards":
				(n = e1(t.child)) === null ? (i = t.child, t.child = null) : (i = n.sibling, n.sibling = null, n1(t)), t1(t, !0, i, null, a, r);
				break;
			case "unstable_legacy-backwards":
				for (n = null, i = t.child, t.child = null; i !== null;) {
					if ((e = i.alternate) !== null && lp(e) === null) {
						t.child = i;
						break;
					}
					e = i.sibling, i.sibling = n, n = i, i = e;
				}
				t1(t, !0, n, null, a, r);
				break;
			case "together":
				t1(t, !1, null, null, void 0, r);
				break;
			case "independent":
				t.memoizedState = null;
				break;
			default: (n = e1(t.child)) === null ? (i = t.child, t.child = null) : (i = n.sibling, n.sibling = null), t1(t, !1, i, n, a, r);
		}
		return t.child;
	}
	function i1(e, t, n) {
		var r = t.pendingProps;
		return mu(t, t.type, r.value), r_(e, t, r.children, n), t.child;
	}
	function a1(e, t, n) {
		if (e !== null && (t.dependencies = e.dependencies), r2 |= t.lanes, (n & t.childLanes) === 0) {
			if (e !== null) {
				if (vu(e, t, n, !1), (n & t.childLanes) === 0) return null;
			} else return null;
		}
		if (e !== null && t.child !== e.child) throw Error(a(153));
		if (t.child !== null) {
			for (e = t.child, n = il(e, e.pendingProps), t.child = n, n.return = t; e.sibling !== null;) e = e.sibling, n = n.sibling = il(e, e.pendingProps), n.return = t;
			n.sibling = null;
		}
		return t.child;
	}
	function o1(e, t) {
		return (e.lanes & t) !== 0 || !!((e = e.dependencies) !== null && yu(e));
	}
	function s1(e, t, n) {
		switch (t.tag) {
			case 3:
				Se(t, t.stateNode.containerInfo), mu(t, ed, e.memoizedState.cache), cu();
				break;
			case 27:
			case 5:
				we(t);
				break;
			case 4:
				Se(t, t.stateNode.containerInfo);
				break;
			case 10:
				mu(t, t.type, t.memoizedProps.value);
				break;
			case 31:
				if (t.memoizedState !== null) return t.flags |= 128, np(t), null;
				break;
			case 13:
				var r = t.memoizedState;
				if (r !== null) {
					if (r.dehydrated !== null) return tp(t), t.flags |= 128, null;
					r = vu(e, t, n, !1);
					var i = t.child.childLanes;
					return r || (n & i) !== 0 ? x_(e, t, n) : (tp(t), (e = a1(e, t, n)) === null ? null : e.sibling);
				}
				tp(t);
				break;
			case 19:
				if (t.flags & 128) return r1(e, t, n);
				if (i = !!(e.flags & 128), r = (n & t.childLanes) !== 0, r ||= (vu(e, t, n, !1), (n & t.childLanes) !== 0), i) {
					if (r) return r1(e, t, n);
					t.flags |= 128;
				}
				if ((i = t.memoizedState) !== null && (i.rendering = null, i.tail = null, i.lastEffect = null), sp(t, op.current), r) break;
				return null;
			case 22: return t.lanes = 0, s_(e, t, n, t.pendingProps);
			case 24: mu(t, ed, e.memoizedState.cache);
		}
		return a1(e, t, n);
	}
	function c1(e, t, n) {
		if (e !== null) {
			if (e.memoizedProps !== t.pendingProps) n_ = !0;
			else {
				if (!o1(e, n) && !(t.flags & 128)) return n_ = !1, s1(e, t, n);
				n_ = !!(e.flags & 131072);
			}
		} else n_ = !1, H && t.flags & 1048576 && Cl(t, gl, t.index);
		switch (t.lanes = 0, t.tag) {
			case 16:
				e: {
					var r = t.pendingProps;
					if (e = Cd(t.elementType), t.type = e, typeof e == "function") rl(e) ? (r = vg(e, r), t.tag = 1, t = g_(null, t, e, r, n)) : (t.tag = 0, t = m_(null, t, e, r, n));
					else {
						if (e != null) {
							var i = e.$$typeof;
							if (i === te) {
								t.tag = 11, t = i_(null, t, e, r, n);
								break e;
							}
							if (i === N) {
								t.tag = 14, t = a_(null, t, e, r, n);
								break e;
							}
							if (i === j) {
								t.tag = 10, t.type = e, t = i1(null, t, n);
								break e;
							}
						}
						throw t = de(e) || e, Error(a(306, t, ""));
					}
				}
				return t;
			case 0: return m_(e, t, t.type, t.pendingProps, n);
			case 1: return r = t.type, i = vg(r, t.pendingProps), g_(e, t, r, i, n);
			case 3:
				e: {
					if (Se(t, t.stateNode.containerInfo), e === null) throw Error(a(387));
					r = t.pendingProps;
					var o = t.memoizedState;
					i = o.element, df(e, t), vf(t, r, null, n);
					var s = t.memoizedState;
					if (r = s.cache, mu(t, ed, r), r !== o.cache && _u(t, [ed], n, !0), _f(), r = s.element, o.isDehydrated) {
						if (o = {
							element: r,
							isDehydrated: !1,
							cache: s.cache
						}, t.updateQueue.baseState = o, t.memoizedState = o, t.flags & 256) {
							t = __(e, t, r, n);
							break e;
						}
						if (r !== i) {
							i = fl(Error(a(424)), t), uu(i), t = __(e, t, r, n);
							break e;
						}
						for (e = (e = t.stateNode.containerInfo).nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e, V = nx(e.firstChild), eu = t, H = !0, tu = null, nu = !0, n = cf(t, null, r, n), t.child = n; n;) n.flags = n.flags & -3 | 0x8001000, n = n.sibling;
					} else {
						if (cu(), r === i) {
							t = a1(e, t, n);
							break e;
						}
						r_(e, t, r, n);
					}
					t = t.child;
				}
				return t;
			case 26: return p_(e, t), e === null ? (n = gx(t.type, null, t.pendingProps, null)) ? t.memoizedState = n : H || (t.stateNode = ob(t.type, t.pendingProps, be.current, t)) : t.memoizedState = gx(t.type, e.memoizedProps, t.pendingProps, e.memoizedState), null;
			case 27: return we(t), e === null && H && (r = t.stateNode = sx(t.type, t.pendingProps, be.current), eu = t, nu = !0, i = V, hb(t.type) ? (rx = i, V = nx(r.firstChild)) : V = i), r_(e, t, t.pendingProps.children, n), p_(e, t), e === null && (t.flags |= 4194304), t.child;
			case 5: return e === null && H && ((i = r = V) && ((r = C8(r, t.type, t.pendingProps, nu)) === null ? i = !1 : (t.stateNode = r, eu = t, V = nx(r.firstChild), nu = !1, i = !0)), i || iu(t)), we(t), i = t.type, o = t.pendingProps, s = e === null ? null : e.memoizedProps, r = o.children, sb(i, o) ? r = null : s !== null && sb(i, s) && (t.flags |= 32), t.memoizedState !== null && (i = xp(e, t, wp, null, null, n), _5._currentValue = i), p_(e, t), r_(e, t, r, n), t.child;
			case 6: return e === null && H && ((e = n = V) && ((n = w8(n, t.pendingProps, nu)) === null ? e = !1 : (t.stateNode = n, eu = t, V = null, e = !0)), e || iu(t)), null;
			case 13: return x_(e, t, n);
			case 4: return Se(t, t.stateNode.containerInfo), r = t.pendingProps, e === null ? t.child = sf(t, null, r, n) : r_(e, t, r, n), t.child;
			case 11: return i_(e, t, t.type, t.pendingProps, n);
			case 7: return r = t.pendingProps, p_(e, t), r_(e, t, r, n), t.child;
			case 8:
			case 12: return r_(e, t, t.pendingProps.children, n), t.child;
			case 10: return i1(e, t, n);
			case 9: return i = t.type._context, r = t.pendingProps.children, bu(t), i = xu(i), r = r(i), t.flags |= 1, r_(e, t, r, n), t.child;
			case 14: return a_(e, t, t.type, t.pendingProps, n);
			case 15: return o_(e, t, t.type, t.pendingProps, n);
			case 19: return r1(e, t, n);
			case 31: return f_(e, t, n);
			case 22: return s_(e, t, n, t.pendingProps);
			case 24: return bu(t), r = xu(ed), e === null ? ((i = md()) === null && (i = q, o = td(), i.pooledCache = o, o.refCount++, o !== null && (i.pooledCacheLanes |= n), i = o), t.memoizedState = {
				parent: r,
				cache: i
			}, uf(t), mu(t, ed, i)) : ((e.lanes & n) !== 0 && (df(e, t), vf(t, null, null, n), _f()), i = e.memoizedState, o = t.memoizedState, i.parent === r ? (r = o.cache, mu(t, ed, r), r !== i.cache && _u(t, [ed], n, !0)) : (i = {
				parent: r,
				cache: r
			}, t.memoizedState = i, t.lanes === 0 && (t.memoizedState = t.updateQueue.baseState = i), mu(t, ed, r))), r_(e, t, t.pendingProps.children, n), t.child;
			case 30: return t.stateNode === null && (t.stateNode = {
				autoName: null,
				paired: null,
				clones: null,
				ref: null
			}), (r = t.pendingProps).name != null && r.name !== "auto" ? t.flags |= e === null ? 18882560 : 18874368 : H && wl(t), e !== null && e.memoizedProps.name !== r.name ? t.flags |= 4194816 : p_(e, t), r_(e, t, r.children, n), t.child;
			case 29: throw t.pendingProps;
		}
		throw Error(a(156, t.tag));
	}
	function l1(e) {
		e.flags |= 4;
	}
	function u1(e, t, n, r, i) {
		var a;
		if ((a = !!(e.mode & 32)) && (a = n === null ? i5(t, r) : i5(t, r) && (r.src !== n.src || r.srcSet !== n.srcSet)), a) {
			if (e.flags |= 16777216, (i & 335544128) === i) {
				if (e.stateNode.complete) e.flags |= 8192;
				else if (p4()) e.flags |= 8192;
				else throw wd = bd, vd;
			}
		} else e.flags &= -16777217;
	}
	function d1(e, t) {
		if (t.type !== "stylesheet" || t.state.loading & 4) e.flags &= -16777217;
		else if (e.flags |= 16777216, !a5(t)) {
			if (p4()) e.flags |= 8192;
			else throw wd = bd, vd;
		}
	}
	function f1(e, t) {
		t !== null && (e.flags |= 4), e.flags & 16384 && (t = e.tag === 22 ? 536870912 : on(), e.lanes |= t, s2 |= t);
	}
	function p1(e, t) {
		if (!H) switch (e.tailMode) {
			case "visible": break;
			case "collapsed":
				for (var n = e.tail, r = null; n !== null;) n.alternate !== null && (r = n), n = n.sibling;
				r === null ? t || e.tail === null ? e.tail = null : e.tail.sibling = null : r.sibling = null;
				break;
			default:
				for (t = e.tail, n = null; t !== null;) t.alternate !== null && (n = t), t = t.sibling;
				n === null ? e.tail = null : n.sibling = null;
		}
	}
	function m1(e) {
		var t = e.alternate !== null && e.alternate.child === e.child, n = 0, r = 0;
		if (t) for (var i = e.child; i !== null;) n |= i.lanes | i.childLanes, r |= i.subtreeFlags & 0x47f00000, r |= i.flags & 0x47f00000, i.return = e, i = i.sibling;
		else for (i = e.child; i !== null;) n |= i.lanes | i.childLanes, r |= i.subtreeFlags, r |= i.flags, i.return = e, i = i.sibling;
		return e.subtreeFlags |= r, e.childLanes = n, t;
	}
	function h1(e, t, n) {
		var r = t.pendingProps;
		switch (Tl(t), t.tag) {
			case 16:
			case 15:
			case 0:
			case 11:
			case 7:
			case 8:
			case 12:
			case 9:
			case 14:
			case 1: return m1(t), null;
			case 3: return n = t.stateNode, r = null, e !== null && (r = e.memoizedState.cache), t.memoizedState.cache !== r && (t.flags |= 2048), hu(ed), Ce(), n.pendingContext && (n.context = n.pendingContext, n.pendingContext = null), (e === null || e.child === null) && (su(t) ? l1(t) : e === null || e.memoizedState.isDehydrated && !(t.flags & 256) || (t.flags |= 1024, lu())), m1(t), null;
			case 26:
				var i = t.type, o = t.memoizedState;
				return e === null ? (l1(t), o === null ? (m1(t), u1(t, i, null, r, n)) : (m1(t), d1(t, o))) : o ? o === e.memoizedState ? (m1(t), t.flags &= -16777217) : (l1(t), m1(t), d1(t, o)) : ((e = e.memoizedProps) !== r && l1(t), m1(t), u1(t, i, e, r, n)), null;
			case 27:
				if (Te(t), n = be.current, i = t.type, e !== null && t.stateNode != null) e.memoizedProps !== r && l1(t);
				else {
					if (!r) {
						if (t.stateNode === null) throw Error(a(166));
						return m1(t), t.subtreeFlags &= -33554433, null;
					}
					e = ve.current, su(t) ? au(t, e) : (e = sx(i, r, n), t.stateNode = e, l1(t));
				}
				return m1(t), t.subtreeFlags &= -33554433, null;
			case 5:
				if (Te(t), i = t.type, e !== null && t.stateNode != null) e.memoizedProps !== r && l1(t);
				else {
					if (!r) {
						if (t.stateNode === null) throw Error(a(166));
						return m1(t), t.subtreeFlags &= -33554433, null;
					}
					if (o = ve.current, su(t)) au(t, o);
					else {
						var s = rb(be.current);
						switch (o) {
							case 1:
								o = s.createElementNS("http://www.w3.org/2000/svg", i);
								break;
							case 2:
								o = s.createElementNS("http://www.w3.org/1998/Math/MathML", i);
								break;
							default: switch (i) {
								case "svg":
									o = s.createElementNS("http://www.w3.org/2000/svg", i);
									break;
								case "math":
									o = s.createElementNS("http://www.w3.org/1998/Math/MathML", i);
									break;
								case "script":
									o = s.createElement("div"), o.innerHTML = "<script><\/script>", o = o.removeChild(o.firstChild);
									break;
								case "select":
									o = typeof r.is == "string" ? s.createElement("select", { is: r.is }) : s.createElement("select"), r.multiple ? o.multiple = !0 : r.size && (o.size = r.size);
									break;
								default: o = typeof r.is == "string" ? s.createElement(i, { is: r.is }) : s.createElement(i);
							}
						}
						o[vn] = t, o[yn] = r;
						e: for (s = t.child; s !== null;) {
							if (s.tag === 5 || s.tag === 6) o.appendChild(s.stateNode);
							else if (s.tag !== 4 && s.tag !== 27 && s.child !== null) {
								s.child.return = s, s = s.child;
								continue;
							}
							if (s === t) break;
							for (; s.sibling === null;) {
								if (s.return === null || s.return === t) break e;
								s = s.return;
							}
							s.sibling.return = s.return, s = s.sibling;
						}
						switch (t.stateNode = o, C6(o, i, r), i) {
							case "button":
							case "input":
							case "select":
							case "textarea":
								r = !!r.autoFocus;
								break;
							case "img":
								r = !0;
								break;
							default: r = !1;
						}
						r && l1(t);
					}
				}
				return m1(t), t.subtreeFlags &= -33554433, u1(t, t.type, e === null ? null : e.memoizedProps, t.pendingProps, n), null;
			case 6:
				if (e && t.stateNode != null) e.memoizedProps !== r && l1(t);
				else {
					if (typeof r != "string" && t.stateNode === null) throw Error(a(166));
					if (e = be.current, su(t)) {
						if (e = t.stateNode, n = t.memoizedProps, r = null, (i = eu) !== null) switch (i.tag) {
							case 27:
							case 5: r = i.memoizedProps;
						}
						e[vn] = t, (e = !!(e.nodeValue === n || r !== null && !0 === r.suppressHydrationWarning || x6(e.nodeValue, n))) || iu(t, !0);
					} else e = rb(e).createTextNode(r), e[vn] = t, t.stateNode = e;
				}
				return m1(t), null;
			case 31:
				if (n = t.memoizedState, e === null || e.memoizedState !== null) {
					if (r = su(t), n !== null) {
						if (e === null) {
							if (!r) throw Error(a(318));
							if (e = t.memoizedState, !(e = e === null ? null : e.dehydrated)) throw Error(a(557));
							e[vn] = t;
						} else cu(), !(t.flags & 128) && (t.memoizedState = null), t.flags |= 4;
						m1(t), e = !1;
					} else n = lu(), e !== null && e.memoizedState !== null && (e.memoizedState.hydrationErrors = n), e = !0;
					if (!e) return t.flags & 256 ? (ap(t), t) : (ap(t), null);
					if (t.flags & 128) throw Error(a(558));
				}
				return m1(t), null;
			case 13:
				if (r = t.memoizedState, e === null || e.memoizedState !== null && e.memoizedState.dehydrated !== null) {
					if (i = su(t), r !== null && r.dehydrated !== null) {
						if (e === null) {
							if (!i) throw Error(a(318));
							if (i = t.memoizedState, !(i = i === null ? null : i.dehydrated)) throw Error(a(317));
							i[vn] = t;
						} else cu(), !(t.flags & 128) && (t.memoizedState = null), t.flags |= 4;
						m1(t), i = !1;
					} else i = lu(), e !== null && e.memoizedState !== null && (e.memoizedState.hydrationErrors = i), i = !0;
					if (!i) return t.flags & 256 ? (ap(t), t) : (ap(t), null);
				}
				return ap(t), t.flags & 128 ? (t.lanes = n, t) : (n = r !== null, e = e !== null && e.memoizedState !== null, n && (r = t.child, i = null, r.alternate !== null && r.alternate.memoizedState !== null && r.alternate.memoizedState.cachePool !== null && (i = r.alternate.memoizedState.cachePool.pool), o = null, r.memoizedState !== null && r.memoizedState.cachePool !== null && (o = r.memoizedState.cachePool.pool), o !== i && (r.flags |= 2048)), n !== e && n && (t.child.flags |= 8192), f1(t, t.updateQueue), m1(t), null);
			case 4: return Ce(), e === null && d6(t.stateNode.containerInfo), t.flags |= 67108864, m1(t), null;
			case 10: return hu(t.type), m1(t), null;
			case 19:
				if (cp(t), (r = t.memoizedState) === null) return m1(t), null;
				if (i = !!(t.flags & 128), (o = r.rendering) === null) {
					if (i) p1(r, !1);
					else {
						if (n2 !== 0 || e !== null && e.flags & 128) for (e = t.child; e !== null;) {
							if ((o = lp(e)) !== null) {
								for (t.flags |= 128, p1(r, !1), e = o.updateQueue, t.updateQueue = e, f1(t, e), t.subtreeFlags = 0, e = n, n = t.child; n !== null;) al(n, e), n = n.sibling;
								return sp(t, op.current & 1 | 2), H && Sl(t, r.treeForkCount), t.child;
							}
							e = e.sibling;
						}
						r.tail !== null && ut() > p2 && (t.flags |= 128, i = !0, p1(r, !1), t.lanes = 4194304);
					}
				} else {
					if (!i) {
						if ((e = lp(o)) !== null) {
							if (t.flags |= 128, i = !0, e = e.updateQueue, t.updateQueue = e, f1(t, e), p1(r, !0), r.tail === null && r.tailMode !== "collapsed" && r.tailMode !== "visible" && !o.alternate && !H) return m1(t), null;
						} else 2 * ut() - r.renderingStartTime > p2 && n !== 536870912 && (t.flags |= 128, i = !0, p1(r, !1), t.lanes = 4194304);
					}
					r.isBackwards ? (o.sibling = t.child, t.child = o) : ((e = r.last) === null ? t.child = o : e.sibling = o, r.last = o);
				}
				if (r.tail !== null) {
					e = r.tail;
					e: {
						for (n = e; n !== null;) {
							if (n.alternate !== null) {
								n = !1;
								break e;
							}
							n = n.sibling;
						}
						n = !0;
					}
					return r.rendering = e, r.tail = e.sibling, r.renderingStartTime = ut(), e.sibling = null, o = op.current, o = i ? o & 1 | 2 : o & 1, r.tailMode === "visible" || r.tailMode === "collapsed" || !n || H ? sp(t, o) : (n = o, L(Ef, t), L(op, n), ep === null && (ep = t)), H && Sl(t, r.treeForkCount), e;
				}
				return m1(t), null;
			case 22:
			case 23: return ap(t), Tf(), r = t.memoizedState !== null, e === null ? r && (t.flags |= 8192) : e.memoizedState !== null !== r && (t.flags |= 8192), r ? n & 536870912 && !(t.flags & 128) && (m1(t), t.subtreeFlags & 6 && (t.flags |= 8192)) : m1(t), (n = t.updateQueue) !== null && f1(t, n.retryQueue), n = null, e !== null && e.memoizedState !== null && e.memoizedState.cachePool !== null && (n = e.memoizedState.cachePool.pool), r = null, t.memoizedState !== null && t.memoizedState.cachePool !== null && (r = t.memoizedState.cachePool.pool), r !== n && (t.flags |= 2048), e !== null && _e(pd), null;
			case 24: return n = null, e !== null && (n = e.memoizedState.cache), t.memoizedState.cache !== n && (t.flags |= 2048), hu(ed), m1(t), null;
			case 25: return null;
			case 30: return t.flags |= 33554432, m1(t), null;
		}
		throw Error(a(156, t.tag));
	}
	function g1(e, t) {
		switch (Tl(t), t.tag) {
			case 1: return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 3: return hu(ed), Ce(), (e = t.flags) & 65536 && !(e & 128) ? (t.flags = e & -65537 | 128, t) : null;
			case 26:
			case 27:
			case 5: return Te(t), null;
			case 31:
				if (t.memoizedState !== null) {
					if (ap(t), t.alternate === null) throw Error(a(340));
					cu();
				}
				return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 13:
				if (ap(t), (e = t.memoizedState) !== null && e.dehydrated !== null) {
					if (t.alternate === null) throw Error(a(340));
					cu();
				}
				return (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 19: return cp(t), (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, (e = t.memoizedState) !== null && (e.rendering = null, e.tail = null), t.flags |= 4, t) : null;
			case 4: return Ce(), null;
			case 10: return hu(t.type), null;
			case 22:
			case 23: return ap(t), Tf(), e !== null && _e(pd), (e = t.flags) & 65536 ? (t.flags = e & -65537 | 128, t) : null;
			case 24: return hu(ed), null;
			default: return null;
		}
	}
	function _1(e, t) {
		switch (Tl(t), t.tag) {
			case 3:
				hu(ed), Ce();
				break;
			case 26:
			case 27:
			case 5:
				Te(t);
				break;
			case 4:
				Ce();
				break;
			case 31:
				t.memoizedState !== null && ap(t);
				break;
			case 13:
				ap(t);
				break;
			case 19:
				cp(t);
				break;
			case 10:
				hu(t.type);
				break;
			case 22:
			case 23:
				ap(t), Tf(), e !== null && _e(pd);
				break;
			case 24: hu(ed);
		}
	}
	function v1(e, t) {
		try {
			var n = t.updateQueue, r = n === null ? null : n.lastEffect;
			if (r !== null) {
				var i = r.next;
				n = i;
				do {
					if ((n.tag & e) === e) {
						r = void 0;
						var a = n.create, o = n.inst;
						r = a(), o.destroy = r;
					}
					n = n.next;
				} while (n !== i);
			}
		} catch (e) {
			Z(t, t.return, e);
		}
	}
	function y1(e, t, n) {
		try {
			var r = t.updateQueue, i = r === null ? null : r.lastEffect;
			if (i !== null) {
				var a = i.next;
				r = a;
				do {
					if ((r.tag & e) === e) {
						var o = r.inst, s = o.destroy;
						if (s !== void 0) {
							o.destroy = void 0, i = t;
							var c = n, l = s;
							try {
								l();
							} catch (e) {
								Z(i, c, e);
							}
						}
					}
					r = r.next;
				} while (r !== a);
			}
		} catch (e) {
			Z(t, t.return, e);
		}
	}
	function b1(e) {
		var t = e.updateQueue;
		if (t !== null) {
			var n = e.stateNode;
			try {
				bf(t, n);
			} catch (t) {
				Z(e, e.return, t);
			}
		}
	}
	function x1(e, t, n) {
		n.props = vg(e.type, e.memoizedProps), n.state = e.memoizedState;
		try {
			n.componentWillUnmount();
		} catch (n) {
			Z(e, t, n);
		}
	}
	function S1(e, t) {
		try {
			var n = e.ref;
			if (n !== null) {
				switch (e.tag) {
					case 26:
					case 27:
					case 5:
						var r = e.stateNode;
						break;
					case 30:
						var i = e.stateNode, a = mc(e.memoizedProps, i);
						(i.ref === null || i.ref.name !== a) && (i.ref = e8(a)), r = i.ref;
						break;
					case 7:
						if (e.stateNode === null) {
							var o = new t8(e);
							f(e.child, !1, v8, o, void 0, void 0), e.stateNode = o;
						}
						r = e.stateNode;
						break;
					default: r = e.stateNode;
				}
				typeof n == "function" ? e.refCleanup = n(r) : n.current = r;
			}
		} catch (n) {
			Z(e, t, n);
		}
	}
	function C1(e, t) {
		var n = e.ref, r = e.refCleanup;
		if (n !== null) {
			if (typeof r == "function") try {
				r();
			} catch (n) {
				Z(e, t, n);
			} finally {
				e.refCleanup = null, (e = e.alternate) != null && (e.refCleanup = null);
			}
			else if (typeof n == "function") try {
				n(null);
			} catch (n) {
				Z(e, t, n);
			}
			else n.current = null;
		}
	}
	function w1(e, t) {
		if ((e.tag === 5 || e.tag === 27 || e.tag === 6) && e.alternate === null && t !== null) for (var n = 0; n < t.length; n++) b8(e.stateNode, t[n]);
	}
	function T1(e) {
		for (var t = e.return; t !== null && (t0(t) && b8(e.stateNode, t.stateNode), !e0(t));) t = t.return;
	}
	function E1(e) {
		for (var t = e.return; t !== null && (t0(t) && x8(e.stateNode, t.stateNode), !e0(t));) t = t.return;
	}
	function e0(e) {
		return e.tag === 5 || e.tag === 3 || e.tag === 27;
	}
	function t0(e) {
		return e && e.tag === 7 && e.stateNode !== null;
	}
	function n0(e) {
		var t = e.type, n = e.memoizedProps, r = e.stateNode;
		try {
			switch (t) {
				case "button":
				case "input":
				case "select":
				case "textarea":
					n.autoFocus && r.focus();
					break;
				case "img": n.src ? r.src = n.src : n.srcSet && (r.srcset = n.srcSet);
			}
		} catch (t) {
			Z(e, e.return, t);
		}
	}
	function r0(e, t, n) {
		try {
			var r = e.stateNode;
			T6(r, e.type, n, t), r[yn] = t;
		} catch (t) {
			Z(e, e.return, t);
		}
	}
	function i0(e) {
		return e.tag === 5 || e.tag === 3 || e.tag === 26 || e.tag === 27 && hb(e.type) || e.tag === 4;
	}
	function a0(e) {
		e: for (;;) {
			for (; e.sibling === null;) {
				if (e.return === null || i0(e.return)) return null;
				e = e.return;
			}
			for (e.sibling.return = e.return, e = e.sibling; e.tag !== 5 && e.tag !== 6 && e.tag !== 18;) {
				if (e.tag === 27 && hb(e.type) || e.flags & 2 || e.child === null || e.tag === 4) continue e;
				e.child.return = e, e = e.child;
			}
			if (!(e.flags & 2)) return e.stateNode;
		}
	}
	function o0(e, t, n, r) {
		var i = e.tag;
		if (i === 5 || i === 6) i = e.stateNode, t ? (n.nodeType === 9 ? n.body : n.nodeName === "HTML" ? n.ownerDocument.body : n).insertBefore(i, t) : ((t = n.nodeType === 9 ? n.body : n.nodeName === "HTML" ? n.ownerDocument.body : n).appendChild(i), (n = n._reactRootContainer) != null || t.onclick !== null || (t.onclick = hi)), w1(e, r), B = !0;
		else if (i !== 4 && (i === 27 && (w1(e, r), r = null, hb(e.type) && (n = e.stateNode, t = null)), (e = e.child) !== null)) for (o0(e, t, n, r), e = e.sibling; e !== null;) o0(e, t, n, r), e = e.sibling;
	}
	function s0(e, t, n, r) {
		var i = e.tag;
		if (i === 5 || i === 6) i = e.stateNode, t ? n.insertBefore(i, t) : n.appendChild(i), w1(e, r), B = !0;
		else if (i !== 4 && (i === 27 && (w1(e, r), r = null, hb(e.type) && (n = e.stateNode)), (e = e.child) !== null)) for (s0(e, t, n, r), e = e.sibling; e !== null;) s0(e, t, n, r), e = e.sibling;
	}
	function c0(e) {
		var t = e.stateNode, n = e.memoizedProps;
		try {
			for (var r = e.type, i = t.attributes; i.length;) t.removeAttributeNode(i[0]);
			C6(t, r, n), t[vn] = e, t[yn] = n;
		} catch (t) {
			Z(e, e.return, t);
		}
	}
	var l0 = !1, u0 = null;
	function d0(e) {
		(e.tag === 30 || e.subtreeFlags & 33554432) && (l0 = !0);
	}
	var f0 = null;
	function p0() {
		var e = f0;
		return f0 = null, e;
	}
	var m0 = 0;
	function h0(e, t, n, r, i) {
		return m0 = 0, g0(e.child, t, n, r, i);
	}
	function g0(e, t, n, r, i) {
		for (var a = !1; e !== null;) {
			if (e.tag === 5) {
				var o = e.stateNode;
				if (r !== null) {
					var s = xb(o);
					r.push(s), s.view && (a = !0);
				} else a || xb(o).view && (a = !0);
				l0 = !0, vb(o, m0 === 0 ? t : t + "_" + m0, n), m0++;
			} else e.tag === 22 && e.memoizedState !== null || e.tag === 30 && i || g0(e.child, t, n, r, i) && (a = !0);
			e = e.sibling;
		}
		return a;
	}
	function _0(e, t) {
		for (; e !== null;) e.tag === 5 ? yb(e.stateNode, e.memoizedProps) : e.tag === 22 && e.memoizedState !== null || e.tag === 30 && t || _0(e.child, t), e = e.sibling;
	}
	function v0(e) {
		if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
			if ((e.tag !== 22 || e.memoizedState === null) && (v0(e), e.tag === 30 && e.flags & 18874368 && e.stateNode.paired)) {
				var t = e.memoizedProps;
				if (t.name == null || t.name === "auto") throw Error(a(544));
				var n = t.name;
				(t = gc(t.default, t.share)) !== "none" && (h0(e, n, t, null, !1) || _0(e.child, !1));
			}
			e = e.sibling;
		}
	}
	function y0(e, t) {
		if (e.tag === 30) {
			var n = e.stateNode, r = e.memoizedProps, i = mc(r, n), a = gc(r.default, n.paired ? r.share : r.enter);
			a === "none" ? v0(e) : h0(e, i, a, null, !1) ? (v0(e), n.paired || t || r4(e, r.onEnter)) : _0(e.child, !1);
		} else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) y0(e, t), e = e.sibling;
		else v0(e);
	}
	function b0(e) {
		if (u0 !== null && u0.size !== 0) {
			var t = u0;
			if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
				if (e.tag !== 22 || e.memoizedState === null) {
					if (e.tag === 30 && e.flags & 18874368) {
						var n = e.memoizedProps, r = n.name;
						if (r != null && r !== "auto") {
							var i = t.get(r);
							if (i !== void 0) {
								var a = gc(n.default, n.share);
								if (a !== "none" && (h0(e, r, a, null, !1) ? (a = e.stateNode, i.paired = a, a.paired = i, r4(e, n.onShare)) : _0(e.child, !1)), t.delete(r), t.size === 0) break;
							}
						}
					}
					b0(e);
				}
				e = e.sibling;
			}
		}
	}
	function x0(e) {
		if (e.tag === 30) {
			var t = e.memoizedProps, n = mc(t, e.stateNode), r = u0 === null ? void 0 : u0.get(n), i = gc(t.default, r === void 0 ? t.exit : t.share);
			i !== "none" && (h0(e, n, i, null, !1) ? r === void 0 ? r4(e, t.onExit) : (i = e.stateNode, r.paired = i, i.paired = r, u0.delete(n), r4(e, t.onShare)) : _0(e.child, !1)), u0 !== null && b0(e);
		} else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) x0(e), e = e.sibling;
		else u0 !== null && b0(e);
	}
	function S0(e) {
		for (e = e.child; e !== null;) {
			if (e.tag === 30) {
				var t = e.memoizedProps, n = mc(t, e.stateNode);
				t = gc(t.default, t.update), e.flags &= -5, t !== "none" && h0(e, n, t, e.memoizedState = [], !1);
			} else e.subtreeFlags & 33554432 && S0(e);
			e = e.sibling;
		}
	}
	function C0(e) {
		if (e.subtreeFlags & 18874368) for (e = e.child; e !== null;) {
			if (e.tag !== 22 || e.memoizedState === null) {
				if (e.tag === 30 && e.flags & 18874368) {
					var t = e.stateNode;
					t.paired !== null && (t.paired = null, _0(e.child, !1));
				}
				C0(e);
			}
			e = e.sibling;
		}
	}
	function w0(e) {
		if (e.tag === 30) e.stateNode.paired = null, _0(e.child, !1), C0(e);
		else if (e.subtreeFlags & 33554432) for (e = e.child; e !== null;) w0(e), e = e.sibling;
		else C0(e);
	}
	function T0(e) {
		for (e = e.child; e !== null;) e.tag === 30 ? _0(e.child, !1) : e.subtreeFlags & 33554432 && T0(e), e = e.sibling;
	}
	function E0(e, t, n, r, i, a, o) {
		for (var s = !1; t !== null;) {
			if (t.tag === 5) {
				var c = t.stateNode;
				if (a !== null && m0 < a.length) {
					var l = a[m0], u = xb(c);
					(l.view || u.view) && (s = !0);
					var d;
					if (d = !(e.flags & 4)) {
						if (u.clip) d = !0;
						else {
							d = l.rect;
							var f = u.rect;
							d = d.y !== f.y || d.x !== f.x || d.height !== f.height || d.width !== f.width;
						}
					}
					d && (e.flags |= 4), u.abs ? u = !l.abs : (l = l.rect, u = u.rect, u = l.height !== u.height || l.width !== u.width), u && (e.flags |= 32);
				} else e.flags |= 32;
				e.flags & 4 && vb(c, m0 === 0 ? n : n + "_" + m0, i), s && e.flags & 4 || (f0 === null && (f0 = []), f0.push(c, m0 === 0 ? r : r + "_" + m0, t.memoizedProps)), m0++;
			} else (t.tag !== 22 || t.memoizedState === null) && (t.tag === 30 && o ? e.flags |= t.flags & 32 : E0(e, t.child, n, r, i, a, o) && (s = !0));
			t = t.sibling;
		}
		return s;
	}
	function ev(e, t) {
		for (e = e.child; e !== null;) {
			if (e.tag === 30) {
				var n = e.memoizedProps, r = e.stateNode, i = mc(n, r), a = gc(n.default, n.update);
				if (t) {
					r = r.clones;
					var o = r === null ? null : r.map(Sb);
				} else o = e.memoizedState, e.memoizedState = null;
				r = e;
				var s = e.child;
				m0 = 0, i = E0(r, s, i, i, a, o, !1), e.flags & 4 && i && (t || r4(e, n.onUpdate));
			} else e.subtreeFlags & 33554432 && ev(e, t);
			e = e.sibling;
		}
	}
	var tv = !1, G = !1, nv = !1, rv = !1, iv = typeof WeakSet == "function" ? WeakSet : Set, av = null, ov = !1, sv = !1, cv = !1, lv = !1;
	function uv(e, t, n) {
		if (e = e.containerInfo, tb = T5, e = _s(e), vs(e)) {
			if ("selectionStart" in e) var r = {
				start: e.selectionStart,
				end: e.selectionEnd
			};
			else e: {
				r = (r = e.ownerDocument) && r.defaultView || window;
				var i = r.getSelection && r.getSelection();
				if (i && i.rangeCount !== 0) {
					r = i.anchorNode;
					var a = i.anchorOffset, o = i.focusNode;
					i = i.focusOffset;
					try {
						r.nodeType, o.nodeType;
					} catch {
						r = null;
						break e;
					}
					var s = 0, c = -1, l = -1, u = 0, d = 0, f = e, p = null;
					t: for (;;) {
						for (var m; f !== r || a !== 0 && f.nodeType !== 3 || (c = s + a), f !== o || i !== 0 && f.nodeType !== 3 || (l = s + i), f.nodeType === 3 && (s += f.nodeValue.length), (m = f.firstChild) !== null;) p = f, f = m;
						for (;;) {
							if (f === e) break t;
							if (p === r && ++u === a && (c = s), p === o && ++d === i && (l = s), (m = f.nextSibling) !== null) break;
							f = p, p = f.parentNode;
						}
						f = m;
					}
					r = c === -1 || l === -1 ? null : {
						start: c,
						end: l
					};
				} else r = null;
			}
			r ||= {
				start: 0,
				end: 0
			};
		} else r = null;
		for (nb = {
			focusedElem: e,
			selectionRange: r
		}, T5 = !1, n = (n & 335544064) === n, av = t, t = n ? 9270 : 1024; av !== null;) {
			if (e = av, n && (r = e.deletions) !== null) for (a = 0; a < r.length; a++) n && x0(r[a]);
			if (e.alternate === null && e.flags & 2) n && d0(e), dv(n);
			else {
				if (e.tag === 22) {
					if (r = e.alternate, e.memoizedState !== null) {
						r !== null && r.memoizedState === null && n && x0(r), dv(n);
						continue;
					}
					if (r !== null && r.memoizedState !== null) {
						n && d0(e), dv(n);
						continue;
					}
				}
				r = e.child, (e.subtreeFlags & t) !== 0 && r !== null ? (r.return = e, av = r) : (n && S0(e), dv(n));
			}
		}
		u0 = null;
	}
	function dv(e) {
		for (; av !== null;) {
			var t = av, n = e, r = t.alternate, i = t.flags;
			switch (t.tag) {
				case 0:
				case 11:
				case 15: break;
				case 1:
					if (i & 1024 && r !== null) {
						n = void 0, i = r.memoizedProps, r = r.memoizedState;
						var o = t.stateNode;
						try {
							var s = vg(t.type, i);
							n = o.getSnapshotBeforeUpdate(s, r), o.__reactInternalSnapshotBeforeUpdate = n;
						} catch (e) {
							Z(t, t.return, e);
						}
					}
					break;
				case 3:
					if (i & 1024) {
						if (r = t.stateNode.containerInfo, (n = r.nodeType) === 9) S8(r);
						else if (n === 1) switch (r.nodeName) {
							case "HEAD":
							case "HTML":
							case "BODY":
								S8(r);
								break;
							default: r.textContent = "";
						}
					}
					break;
				case 5:
				case 26:
				case 27:
				case 6:
				case 4:
				case 17: break;
				case 30:
					n && r !== null && (n = mc(r.memoizedProps, r.stateNode), i = t.memoizedProps, (i = gc(i.default, i.update)) !== "none" && h0(r, n, i, r.memoizedState = [], !0));
					break;
				default: if (i & 1024) throw Error(a(163));
			}
			if ((r = t.sibling) !== null) {
				r.return = t.return, av = r;
				break;
			}
			av = t.return;
		}
	}
	function fv(e, t, n) {
		var r = n.flags;
		switch (n.tag) {
			case 0:
			case 11:
			case 15:
				ay(e, n), r & 4 && v1(5, n);
				break;
			case 1:
				if (ay(e, n), r & 4) {
					if (e = n.stateNode, t === null) try {
						e.componentDidMount();
					} catch (e) {
						Z(n, n.return, e);
					}
					else {
						var i = vg(n.type, t.memoizedProps);
						t = t.memoizedState;
						try {
							e.componentDidUpdate(i, t, e.__reactInternalSnapshotBeforeUpdate);
						} catch (e) {
							Z(n, n.return, e);
						}
					}
				}
				r & 64 && b1(n), r & 512 && S1(n, n.return);
				break;
			case 3:
				if (ay(e, n), r & 64 && (e = n.updateQueue) !== null) {
					if (t = null, n.child !== null) switch (n.child.tag) {
						case 27:
						case 5:
						case 1: t = n.child.stateNode;
					}
					try {
						bf(e, t);
					} catch (e) {
						Z(n, n.return, e);
					}
				}
				break;
			case 27: t === null && r & 4 && c0(n);
			case 26:
			case 5:
				ay(e, n), t === null && r & 4 && n0(n), r & 512 && S1(n, n.return);
				break;
			case 12:
				ay(e, n);
				break;
			case 31:
				ay(e, n), r & 4 && xv(e, n);
				break;
			case 13:
				ay(e, n), r & 4 && Sv(e, n), r & 64 && (e = n.memoizedState) !== null && (e = e.dehydrated) !== null && (n = p3.bind(null, n), tx(e, n));
				break;
			case 22:
				if (!(r = n.memoizedState !== null || tv)) {
					var a = t !== null && t.memoizedState !== null || G;
					t = tv, i = G, tv = r, (G = a) && !i ? (r = 2, n.subtreeFlags & 8772 && (r |= 1), sy(e, n, r)) : ay(e, n), tv = t, G = i;
				}
				break;
			case 30:
				ay(e, n), r & 512 && S1(n, n.return);
				break;
			case 7: r & 512 && S1(n, n.return);
			default: ay(e, n);
		}
	}
	function pv(e, t) {
		for (e = e.child; e !== null;) mv(e, t), e = e.sibling;
	}
	function mv(e, t) {
		switch (e.tag) {
			case 5:
			case 26:
				try {
					var n = e.stateNode;
					if (t) {
						var r = n.style;
						typeof r.setProperty == "function" ? r.setProperty("display", "none", "important") : r.display = "none";
					} else {
						var i = e.stateNode, a = e.memoizedProps.style, o = a != null && a.hasOwnProperty("display") ? a.display : null;
						i.style.display = o == null || typeof o == "boolean" ? "" : ("" + o).trim();
					}
				} catch (t) {
					Z(e, e.return, t);
				}
				hv(e, t);
				break;
			case 6:
				try {
					e.stateNode.nodeValue = t ? "" : e.memoizedProps, B = !0;
				} catch (t) {
					Z(e, e.return, t);
				}
				break;
			case 18:
				try {
					var s = e.stateNode;
					t ? _b(s, !0) : _b(e.stateNode, !1);
				} catch (t) {
					Z(e, e.return, t);
				}
				break;
			case 22:
			case 23:
				e.memoizedState === null && pv(e, t);
				break;
			default: pv(e, t);
		}
	}
	function hv(e, t) {
		if (e.subtreeFlags & 67108864) for (e = e.child; e !== null;) {
			e: {
				var n = e, r = t;
				switch (n.tag) {
					case 4:
						mv(n, r);
						break e;
					case 22:
						n.memoizedState === null && hv(n, r);
						break e;
					default: hv(n, r);
				}
			}
			e = e.sibling;
		}
	}
	function gv(e) {
		var t = e.alternate;
		t !== null && (e.alternate = null, gv(t)), e.child = null, e.deletions = null, e.sibling = null, e.tag === 5 && (t = e.stateNode) !== null && er(t), e.stateNode = null, e.return = null, e.dependencies = null, e.memoizedProps = null, e.memoizedState = null, e.pendingProps = null, e.stateNode = null, e.updateQueue = null;
	}
	var _v = null, vv = !1;
	function yv(e, t, n) {
		for (n = n.child; n !== null;) bv(e, t, n), n = n.sibling;
	}
	function bv(e, t, n) {
		if (bt && typeof bt.onCommitFiberUnmount == "function") try {
			bt.onCommitFiberUnmount(yt, n);
		} catch {}
		switch (n.tag) {
			case 26:
				G || C1(n, t), yv(e, t, n), n.memoizedState ? n.memoizedState.count-- : n.stateNode && !G && (n = n.stateNode).parentNode.removeChild(n);
				break;
			case 27:
				G || C1(n, t), E1(n);
				var r = _v, i = vv;
				hb(n.type) && (_v = n.stateNode, vv = !1), yv(e, t, n), cx(n.stateNode, n.type, n.memoizedProps), _v = r, vv = i;
				break;
			case 5: G || C1(n, t), E1(n);
			case 6:
				if (n.tag === 6 && E1(n), r = _v, i = vv, _v = null, yv(e, t, n), _v = r, vv = i, _v !== null) {
					if (vv) try {
						(_v.nodeType === 9 ? _v.body : _v.nodeName === "HTML" ? _v.ownerDocument.body : _v).removeChild(n.stateNode), B = !0;
					} catch (e) {
						Z(n, t, e);
					}
					else try {
						_v.removeChild(n.stateNode), B = !0;
					} catch (e) {
						Z(n, t, e);
					}
				}
				break;
			case 18:
				_v !== null && (vv ? (e = _v, gb(e.nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e, n.stateNode), w7(e)) : gb(_v, n.stateNode));
				break;
			case 4:
				r = _v, i = vv, _v = n.stateNode.containerInfo, vv = !0, yv(e, t, n), _v = r, vv = i;
				break;
			case 0:
			case 11:
			case 14:
			case 15:
				y1(2, n, t), G || y1(4, n, t), yv(e, t, n);
				break;
			case 1:
				G || (C1(n, t), typeof (r = n.stateNode).componentWillUnmount == "function" && x1(n, t, r)), yv(e, t, n);
				break;
			case 21:
				yv(e, t, n);
				break;
			case 22:
				G = (r = G) || n.memoizedState !== null, yv(e, t, n), G = r;
				break;
			case 30:
				C1(n, t), yv(e, t, n);
				break;
			case 7:
				G || C1(n, t), yv(e, t, n);
				break;
			default: yv(e, t, n);
		}
	}
	function xv(e, t) {
		if (t.memoizedState === null && (e = t.alternate) !== null && (e = e.memoizedState) !== null) {
			e = e.dehydrated;
			try {
				w7(e);
			} catch (e) {
				Z(t, t.return, e);
			}
		}
	}
	function Sv(e, t) {
		if (t.memoizedState === null && (e = t.alternate) !== null && (e = e.memoizedState) !== null && (e = e.dehydrated) !== null) try {
			w7(e);
		} catch (e) {
			Z(t, t.return, e);
		}
	}
	function Cv(e) {
		switch (e.tag) {
			case 31:
			case 13:
			case 19:
				var t = e.stateNode;
				return t === null && (t = e.stateNode = new iv()), t;
			case 22: return e = e.stateNode, (t = e._retryCache) === null && (t = e._retryCache = new iv()), t;
			default: throw Error(a(435, e.tag));
		}
	}
	function wv(e, t) {
		var n = Cv(e);
		t.forEach(function(t) {
			if (!n.has(t)) {
				n.add(t);
				var r = m3.bind(null, e, t);
				t.then(r, r);
			}
		});
	}
	function Tv(e, t, n) {
		var r = t.deletions;
		if (r !== null) for (var i = 0; i < r.length; i++) {
			var o = r[i], s = e, c = t, l = c;
			e: for (; l !== null;) {
				switch (l.tag) {
					case 27:
						if (hb(l.type)) {
							_v = l.stateNode, vv = !1;
							break e;
						}
						break;
					case 5:
						_v = l.stateNode, vv = !1;
						break e;
					case 3:
					case 4:
						_v = l.stateNode.containerInfo, vv = !0;
						break e;
				}
				l = l.return;
			}
			if (_v === null) throw Error(a(160));
			bv(s, c, o), _v = null, vv = !1, (s = o.alternate) !== null && (s.return = null), o.return = null;
		}
		if (t.subtreeFlags & 13886) for (t = t.child; t !== null;) ey(t, e, n), t = t.sibling;
	}
	var Ev = null;
	function ey(e, t, n) {
		var r = e.alternate, i = e.flags;
		switch (e.tag) {
			case 0:
			case 11:
			case 14:
			case 15:
				if (i & 4 && (r = e.updateQueue, (r = r === null ? null : r.events) !== null)) for (var o = 0; o < r.length; o++) {
					var s = r[o];
					s.ref.impl = s.nextImpl;
				}
				Tv(t, e, n), ty(e), i & 4 && (y1(3, e, e.return), v1(3, e), y1(5, e, e.return));
				break;
			case 1:
				Tv(t, e, n), ty(e), i & 512 && (G || r === null || C1(r, r.return)), i & 64 && tv && (e = e.updateQueue) !== null && (t = e.callbacks) !== null && (n = e.shared.hiddenCallbacks, e.shared.hiddenCallbacks = n === null ? t : n.concat(t));
				break;
			case 26:
				if (o = Ev, Tv(t, e, n), ty(e), i & 512 && (G || r === null || C1(r, r.return)), i & 4) {
					if (i = r === null ? null : r.memoizedState, n = e.memoizedState, r === null) {
						if (n === null) {
							if (e.stateNode === null) {
								if (tv) e.stateNode = ob(e.type, e.memoizedProps, t.containerInfo, e);
								else {
									e: {
										t = e.type, n = e.memoizedProps, i = o.ownerDocument || o;
										t: switch (t) {
											case "title":
												(!(r = i.getElementsByTagName("title")[0]) || r[Tn] || r[vn] || r.namespaceURI === "http://www.w3.org/2000/svg" || r.hasAttribute("itemprop")) && (r = i.createElement(t), i.head.insertBefore(r, i.querySelector("head > title"))), C6(r, t, n), r[vn] = e, ar(r), t = r;
												break e;
											case "link":
												if (o = t5("link", "href", i).get(t + (n.href || ""))) {
													for (s = 0; s < o.length; s++) if ((r = o[s]).getAttribute("href") === (n.href == null || n.href === "" ? null : n.href) && r.getAttribute("rel") === (n.rel == null ? null : n.rel) && r.getAttribute("title") === (n.title == null ? null : n.title) && r.getAttribute("crossorigin") === (n.crossOrigin == null ? null : n.crossOrigin)) {
														o.splice(s, 1);
														break t;
													}
												}
												r = i.createElement(t), C6(r, t, n), i.head.appendChild(r);
												break;
											case "meta":
												if (o = t5("meta", "content", i).get(t + (n.content || ""))) {
													for (s = 0; s < o.length; s++) if ((r = o[s]).getAttribute("content") === (n.content == null ? null : "" + n.content) && r.getAttribute("name") === (n.name == null ? null : n.name) && r.getAttribute("property") === (n.property == null ? null : n.property) && r.getAttribute("http-equiv") === (n.httpEquiv == null ? null : n.httpEquiv) && r.getAttribute("charset") === (n.charSet == null ? null : n.charSet)) {
														o.splice(s, 1);
														break t;
													}
												}
												r = i.createElement(t), C6(r, t, n), i.head.appendChild(r);
												break;
											default: throw Error(a(468, t));
										}
										r[vn] = e, ar(r), t = r;
									}
									e.stateNode = t;
								}
							} else tv || n5(o, e.type, e.stateNode);
						} else e.stateNode = Cx(o, n, e.memoizedProps);
					} else i === n ? n === null && e.stateNode !== null && r0(e, e.memoizedProps, r.memoizedProps) : (i === null ? (t = r.stateNode) === null || G || t.parentNode.removeChild(t) : i.count--, n === null ? tv || n5(o, e.type, e.stateNode) : Cx(o, n, e.memoizedProps));
				}
				break;
			case 27:
				Tv(t, e, n), ty(e), i & 512 && (G || r === null || C1(r, r.return)), r !== null && i & 4 && r0(e, e.memoizedProps, r.memoizedProps);
				break;
			case 5:
				if (o = nv, nv = !1, Tv(t, e, n), nv = o, ty(e), i & 512 && (G || r === null || C1(r, r.return)), e.flags & 32) {
					t = e.stateNode;
					try {
						si(t, ""), B = !0;
					} catch (t) {
						Z(e, e.return, t);
					}
				}
				i & 4 && e.stateNode != null && (t = e.memoizedProps, r0(e, t, r === null ? t : r.memoizedProps)), i & 1024 && (rv = !0);
				break;
			case 6:
				if (Tv(t, e, n), ty(e), i & 4) {
					if (e.stateNode === null) throw Error(a(162));
					t = e.memoizedProps, n = e.stateNode;
					try {
						n.nodeValue = t, B = !0;
					} catch (t) {
						Z(e, e.return, t);
					}
				}
				break;
			case 3:
				if (B = !1, e5 = null, o = Ev, Ev = fx(t.containerInfo), Tv(t, e, n), Ev = o, ty(e), i & 4 && r !== null && r.memoizedState.isDehydrated) try {
					w7(t.containerInfo);
				} catch (t) {
					Z(e, e.return, t);
				}
				rv && (rv = !1, ny(e)), B = !1;
				break;
			case 4:
				i = nv, nv = tv, r = _r(), o = Ev, Ev = fx(e.stateNode.containerInfo), Tv(t, e, n), ty(e), Ev = o, B && sv && (cv = !0), B = r, nv = i;
				break;
			case 12:
				Tv(t, e, n), ty(e);
				break;
			case 31:
				Tv(t, e, n), ty(e), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, wv(e, t));
				break;
			case 13:
				Tv(t, e, n), ty(e), e.child.flags & 8192 && e.memoizedState !== null != (r !== null && r.memoizedState !== null) && (d2 = ut()), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, wv(e, t));
				break;
			case 22:
				o = e.memoizedState !== null, s = r !== null && r.memoizedState !== null;
				var c = tv, l = G, u = nv;
				tv = c || o, nv = u || o, G = l || s, Tv(t, e, n), G = l, nv = u, tv = c, ty(e), i & 8192 && (t = e.stateNode, t._visibility = o ? t._visibility & -2 : t._visibility | 1, !o || r === null || s || tv || G || (t = s || G, n = tv, r = G, tv = o || tv, G = t, oy(e, 2), tv = n, G = r), !o && nv || pv(e, o)), i & 4 && (t = e.updateQueue) !== null && (n = t.retryQueue) !== null && (t.retryQueue = null, wv(e, n));
				break;
			case 19:
				Tv(t, e, n), ty(e), i & 4 && (t = e.updateQueue) !== null && (e.updateQueue = null, wv(e, t));
				break;
			case 30:
				i & 512 && (G || r === null || C1(r, r.return)), i = _r(), o = sv, s = (n & 335544064) === n, c = e.memoizedProps, sv = s && gc(c.default, c.update) !== "none", Tv(t, e, n), ty(e), s && r !== null && B && (e.flags |= 4), sv = o, B = i;
				break;
			case 21: break;
			case 7: i & 512 && (G || r === null || C1(r, r.return)), r && r.stateNode !== null && (r.stateNode._fragmentFiber = e);
			default: Tv(t, e, n), ty(e);
		}
	}
	function ty(e) {
		var t = e.flags;
		if (t & 2) {
			try {
				for (var n, r = e.return; r !== null;) {
					if (i0(r)) {
						n = r;
						break;
					}
					r = r.return;
				}
				r = null;
				for (var i = e.return; i !== null;) {
					if (t0(i)) {
						var o = i.stateNode;
						r === null ? r = [o] : r.push(o);
					}
					if (e0(i)) break;
					i = i.return;
				}
				var s = r;
				if (n == null) throw Error(a(160));
				switch (n.tag) {
					case 27:
						var c = n.stateNode;
						s0(e, a0(e), c, s);
						break;
					case 5:
						var l = n.stateNode;
						n.flags & 32 && (si(l, ""), n.flags &= -33), s0(e, a0(e), l, s);
						break;
					case 3:
					case 4:
						var u = n.stateNode.containerInfo;
						o0(e, a0(e), u, s);
						break;
					default: throw Error(a(161));
				}
			} catch (t) {
				Z(e, e.return, t);
			}
			e.flags &= -3;
		}
		t & 4096 && (e.flags &= -4097);
	}
	function ny(e) {
		if (e.subtreeFlags & 1024) for (e = e.child; e !== null;) {
			var t = e;
			ny(t), t.tag === 5 && t.flags & 1024 && (t = t.stateNode, T5 = !0, t.reset(), T5 = !1), e = e.sibling;
		}
	}
	function ry(e, t) {
		if (t.subtreeFlags & 9270) for (t = t.child; t !== null;) iy(t, e), t = t.sibling;
		else ev(t, !1);
	}
	function iy(e, t) {
		var n = e.alternate;
		if (n === null) y0(e, !1);
		else switch (e.tag) {
			case 3:
				if (lv = ov = !1, p0(), ry(t, e), !ov && !cv) {
					if ((e = f0) !== null) for (var r = 0; r < e.length; r += 3) {
						n = e[r];
						var i = e[r + 1];
						yb(n, e[r + 2]), (n = n.ownerDocument.documentElement) !== null && n.animate({
							opacity: [0, 0],
							pointerEvents: ["none", "none"]
						}, {
							duration: 0,
							fill: "forwards",
							pseudoElement: "::view-transition-group(" + i + ")"
						});
					}
					e = t.containerInfo, (e = e.nodeType === 9 ? e.documentElement : e.ownerDocument.documentElement) !== null && e.style.viewTransitionName === "" && (e.style.viewTransitionName = "none", e.animate({
						opacity: [0, 0],
						pointerEvents: ["none", "none"]
					}, {
						duration: 0,
						fill: "forwards",
						pseudoElement: "::view-transition-group(root)"
					}), e.animate({
						width: [0, 0],
						height: [0, 0]
					}, {
						duration: 0,
						fill: "forwards",
						pseudoElement: "::view-transition"
					})), lv = !0;
				}
				f0 = null;
				break;
			case 5:
				ry(t, e);
				break;
			case 4:
				r = ov, ov = !1, ry(t, e), ov && (cv = !0), ov = r;
				break;
			case 22:
				e.memoizedState === null && (n.memoizedState === null ? ry(t, e) : y0(e, !1));
				break;
			case 30:
				r = ov, i = p0(), ov = !1, ry(t, e), ov && (e.flags |= 4);
				var a = e.memoizedProps, o = e.stateNode;
				t = mc(a, o), o = mc(n.memoizedProps, o);
				var s = gc(a.default, a.update);
				s === "none" ? t = !1 : (a = n.memoizedState, n.memoizedState = null, n = e.child, m0 = 0, t = E0(e, n, t, o, s, a, !0), m0 !== (a === null ? 0 : a.length) && (e.flags |= 32)), e.flags & 4 && t ? (r4(e, e.memoizedProps.onUpdate), f0 = i) : i !== null && (i.push.apply(i, f0), f0 = i), ov = e.flags & 32 ? !0 : r;
				break;
			default: ry(t, e);
		}
	}
	function ay(e, t) {
		if (t.subtreeFlags & 8772) for (t = t.child; t !== null;) fv(e, t.alternate, t), t = t.sibling;
	}
	function oy(e, t) {
		for (e = e.child; e !== null;) {
			var n = e, r = t;
			switch (n.tag) {
				case 0:
				case 11:
				case 14:
				case 15:
					y1(4, n, n.return), oy(n, r);
					break;
				case 1:
					C1(n, n.return);
					var i = n.stateNode;
					typeof i.componentWillUnmount == "function" && x1(n, n.return, i), oy(n, r);
					break;
				case 27: r & 2 && cx(n.stateNode, n.type, n.memoizedProps);
				case 5:
					C1(n, n.return), n.tag !== 5 && n.tag !== 27 || E1(n), oy(n, r);
					break;
				case 6:
					E1(n);
					break;
				case 26:
					C1(n, n.return), i = n.stateNode, n.memoizedState !== null || i === null || G || i.parentNode.removeChild(i), oy(n, r);
					break;
				case 22:
					n.memoizedState === null && oy(n, r);
					break;
				case 30:
					C1(n, n.return), oy(n, r);
					break;
				case 7: C1(n, n.return);
				default: oy(n, r);
			}
			e = e.sibling;
		}
	}
	function sy(e, t, n) {
		for (n = t.subtreeFlags & 8772 ? n : n & -2, t = t.child; t !== null;) {
			var r = t.alternate, i = e, a = t, o = a.flags, s = !!(n & 1);
			switch (a.tag) {
				case 0:
				case 11:
				case 15:
					sy(i, a, n), v1(4, a);
					break;
				case 1:
					if (sy(i, a, n), r = a, typeof (i = r.stateNode).componentDidMount == "function") try {
						i.componentDidMount();
					} catch (e) {
						Z(r, r.return, e);
					}
					if (r = a, (i = r.updateQueue) !== null) {
						var c = r.stateNode;
						try {
							var l = i.shared.hiddenCallbacks;
							if (l !== null) for (i.shared.hiddenCallbacks = null, i = 0; i < l.length; i++) yf(l[i], c);
						} catch (e) {
							Z(r, r.return, e);
						}
					}
					s && o & 64 && b1(a), S1(a, a.return);
					break;
				case 27: n & 2 && c0(a);
				case 5:
					a.tag !== 5 && a.tag !== 27 || T1(a), sy(i, a, n), s && r === null && o & 4 && n0(a), S1(a, a.return);
					break;
				case 6:
					T1(a);
					break;
				case 26:
					c = a.stateNode, a.memoizedState !== null || c === null || tv || n5(fx(c.ownerDocument), a.type, c), sy(i, a, n), s && r === null && o & 4 && n0(a), S1(a, a.return);
					break;
				case 12:
					sy(i, a, n);
					break;
				case 31:
					sy(i, a, n), s && o & 4 && xv(i, a);
					break;
				case 13:
					sy(i, a, n), s && o & 4 && Sv(i, a);
					break;
				case 22:
					a.memoizedState === null && sy(i, a, n), S1(a, a.return);
					break;
				case 30:
					sy(i, a, n), S1(a, a.return);
					break;
				case 7: S1(a, a.return);
				default: sy(i, a, n);
			}
			t = t.sibling;
		}
	}
	function cy(e, t) {
		var n = null;
		e !== null && e.memoizedState !== null && e.memoizedState.cachePool !== null && (n = e.memoizedState.cachePool.pool), e = null, t.memoizedState !== null && t.memoizedState.cachePool !== null && (e = t.memoizedState.cachePool.pool), e !== n && (e != null && e.refCount++, n != null && nd(n));
	}
	function ly(e, t) {
		e = null, t.alternate !== null && (e = t.alternate.memoizedState.cache), (t = t.memoizedState.cache) !== e && (t.refCount++, e != null && nd(e));
	}
	function uy(e, t, n, r) {
		var i = (n & 335544064) === n;
		if (t.subtreeFlags & (i ? 10262 : 10256)) for (t = t.child; t !== null;) dy(e, t, n, r), t = t.sibling;
		else i && T0(t);
	}
	function dy(e, t, n, r) {
		var i = (n & 335544064) === n;
		i && t.alternate === null && t.return !== null && t.return.alternate !== null && w0(t);
		var a = t.flags;
		switch (t.tag) {
			case 0:
			case 11:
			case 15:
				uy(e, t, n, r), a & 2048 && v1(9, t);
				break;
			case 1:
				uy(e, t, n, r);
				break;
			case 3:
				uy(e, t, n, r), i && lv && (e = e.containerInfo, (e = e.nodeType === 9 ? e.body : e.nodeName === "HTML" ? e.ownerDocument.body : e).style.viewTransitionName === "root" && (e.style.viewTransitionName = ""), (e = e.ownerDocument.documentElement) !== null && e.style.viewTransitionName === "none" && (e.style.viewTransitionName = "")), a & 2048 && (a = null, t.alternate !== null && (a = t.alternate.memoizedState.cache), (t = t.memoizedState.cache) !== a && (t.refCount++, a != null && nd(a)));
				break;
			case 12:
				if (a & 2048) {
					uy(e, t, n, r), a = t.stateNode;
					try {
						var o = t.memoizedProps, s = o.id, c = o.onPostCommit;
						typeof c == "function" && c(s, t.alternate === null ? "mount" : "update", a.passiveEffectDuration, -0);
					} catch (e) {
						Z(t, t.return, e);
					}
				} else uy(e, t, n, r);
				break;
			case 31:
			case 13:
				uy(e, t, n, r);
				break;
			case 23: break;
			case 22:
				o = t.stateNode, s = t.alternate, t.memoizedState === null ? (i && s !== null && s.memoizedState !== null && w0(t), o._visibility & 2 ? uy(e, t, n, r) : (o._visibility |= 2, fy(e, t, n, r, !!(t.subtreeFlags & 10256) || !1))) : (i && s !== null && s.memoizedState === null && w0(s), o._visibility & 2 ? uy(e, t, n, r) : py(e, t)), a & 2048 && cy(s, t);
				break;
			case 24:
				uy(e, t, n, r), a & 2048 && ly(t.alternate, t);
				break;
			case 30:
				i && (a = t.alternate) !== null && (_0(a.child, !0), _0(t.child, !0)), uy(e, t, n, r);
				break;
			default: uy(e, t, n, r);
		}
	}
	function fy(e, t, n, r, i) {
		for (i &&= !!(t.subtreeFlags & 10256) || !1, t = t.child; t !== null;) {
			var a = e, o = t, s = n, c = r, l = o.flags;
			switch (o.tag) {
				case 0:
				case 11:
				case 15:
					fy(a, o, s, c, i), v1(8, o);
					break;
				case 23: break;
				case 22:
					var u = o.stateNode;
					o.memoizedState === null ? (u._visibility |= 2, fy(a, o, s, c, i)) : u._visibility & 2 ? fy(a, o, s, c, i) : py(a, o), i && l & 2048 && cy(o.alternate, o);
					break;
				case 24:
					fy(a, o, s, c, i), i && l & 2048 && ly(o.alternate, o);
					break;
				default: fy(a, o, s, c, i);
			}
			t = t.sibling;
		}
	}
	function py(e, t) {
		if (t.subtreeFlags & 10256) for (t = t.child; t !== null;) {
			var n = e, r = t, i = r.flags;
			switch (r.tag) {
				case 22:
					py(n, r), i & 2048 && cy(r.alternate, r);
					break;
				case 24:
					py(n, r), i & 2048 && ly(r.alternate, r);
					break;
				default: py(n, r);
			}
			t = t.sibling;
		}
	}
	var my = 8192;
	function hy(e, t, n) {
		if (e.subtreeFlags & my) for (e = e.child; e !== null;) gy(e, t, n), e = e.sibling;
	}
	function gy(e, t, n) {
		switch (e.tag) {
			case 26:
				hy(e, t, n), e.flags & my && (e.memoizedState === null ? (e = e.stateNode, (t & 335544128) === t && s5(n, e)) : c5(n, Ev, e.memoizedState, e.memoizedProps));
				break;
			case 5:
				hy(e, t, n), e.flags & my && (e = e.stateNode, (t & 335544128) === t && s5(n, e));
				break;
			case 3:
			case 4:
				var r = Ev;
				Ev = fx(e.stateNode.containerInfo), hy(e, t, n), Ev = r;
				break;
			case 22:
				e.memoizedState === null && ((r = e.alternate) !== null && r.memoizedState !== null ? (r = my, my = 16777216, hy(e, t, n), my = r) : hy(e, t, n));
				break;
			case 30:
				if ((e.flags & my) !== 0 && (r = e.memoizedProps.name) != null && r !== "auto") {
					var i = e.stateNode;
					i.paired = null, u0 === null && (u0 = /* @__PURE__ */ new Map()), u0.set(r, i);
				}
				hy(e, t, n);
				break;
			default: hy(e, t, n);
		}
	}
	function _y(e) {
		var t = e.alternate;
		if (t !== null && (e = t.child) !== null) {
			t.child = null;
			do
				t = e.sibling, e.sibling = null, e = t;
			while (e !== null);
		}
	}
	function vy(e) {
		var t = e.deletions;
		if (e.flags & 16) {
			if (t !== null) for (var n = 0; n < t.length; n++) {
				var r = t[n];
				av = r, xy(r, e);
			}
			_y(e);
		}
		if (e.subtreeFlags & 10256) for (e = e.child; e !== null;) yy(e), e = e.sibling;
	}
	function yy(e) {
		switch (e.tag) {
			case 0:
			case 11:
			case 15:
				vy(e), e.flags & 2048 && y1(9, e, e.return);
				break;
			case 3:
			case 12:
				vy(e);
				break;
			case 22:
				var t = e.stateNode;
				e.memoizedState !== null && t._visibility & 2 && (e.return === null || e.return.tag !== 13) ? (t._visibility &= -3, by(e)) : vy(e);
				break;
			default: vy(e);
		}
	}
	function by(e) {
		var t = e.deletions;
		if (e.flags & 16) {
			if (t !== null) for (var n = 0; n < t.length; n++) {
				var r = t[n];
				av = r, xy(r, e);
			}
			_y(e);
		}
		for (e = e.child; e !== null;) {
			switch ((t = e).tag) {
				case 0:
				case 11:
				case 15:
					y1(8, t, t.return), by(t);
					break;
				case 22:
					(n = t.stateNode)._visibility & 2 && (n._visibility &= -3, by(t));
					break;
				default: by(t);
			}
			e = e.sibling;
		}
	}
	function xy(e, t) {
		for (; av !== null;) {
			var n = av;
			switch (n.tag) {
				case 0:
				case 11:
				case 15:
					y1(8, n, t);
					break;
				case 23:
				case 22:
					if (n.memoizedState !== null && n.memoizedState.cachePool !== null) {
						var r = n.memoizedState.cachePool.pool;
						r != null && r.refCount++;
					}
					break;
				case 24: nd(n.memoizedState.cache);
			}
			if ((r = n.child) !== null) r.return = n, av = r;
			else for (n = e; av !== null;) {
				r = av;
				var i = r.sibling, a = r.return;
				if (gv(r), r === n) {
					av = null;
					break;
				}
				if (i !== null) {
					i.return = a, av = i;
					break;
				}
				av = a;
			}
		}
	}
	var Sy = {
		getCacheForType: function(e) {
			var t = xu(ed), n = t.data.get(e);
			return n === void 0 && (n = e(), t.data.set(e, n)), n;
		},
		cacheSignal: function() {
			return xu(ed).controller.signal;
		}
	}, Cy = typeof WeakMap == "function" ? WeakMap : Map, K = 0, q = null, J = null, Y = 0, X = 0, wy = null, Ty = !1, Ey = !1, e2 = !1, t2 = 0, n2 = 0, r2 = 0, i2 = 0, a2 = 0, o2 = 0, s2 = 0, c2 = null, l2 = null, u2 = !1, d2 = 0, f2 = 0, p2 = 1e400, m2 = null, h2 = null, g2 = 0, _2 = null, v2 = null, y2 = 0, b2 = 0, x2 = null, S2 = null, C2 = null, w2 = null, T2 = null, E2 = 0, e4 = null;
	function t4() {
		return K & 2 && Y !== 0 ? Y & -Y : F.T === null ? hn() : t6();
	}
	function n4() {
		if (o2 === 0) {
			if (!(Y & 536870912) || H) {
				var e = Et;
				!((Et <<= 1) & 3932160) && (Et = 262144), o2 = e;
			} else o2 = 536870912;
		}
		return (e = Ef.current) !== null && (e.flags |= 32), o2;
	}
	function r4(e, t) {
		if (t != null) {
			var n = e.stateNode, r = n.ref;
			r === null && (r = n.ref = e8(mc(e.memoizedProps, n))), w2 === null && (w2 = []), w2.push(t.bind(null, r));
		}
	}
	function i4(e, t, n) {
		(e === q && (X === 2 || X === 9) || e.cancelPendingCommit !== null) && (d4(e, 0), c4(e, Y, o2, !1)), cn(e, n), K & 2 && e === q || (e === q && (!(K & 2) && (i2 |= n), n2 === 4 && c4(e, Y, o2, !1)), x3(e));
	}
	function a4(e, t, n) {
		if (K & 6) throw Error(a(327));
		var r = !n && !(t & 127) && (t & e.expiredLanes) === 0 || nn(e, t), i = r ? y4(e, t) : _4(e, t, !0), o = r;
		do {
			if (i === 0) {
				Ey && !r && c4(e, t, 0, !1);
				break;
			}
			if (n = e.current.alternate, o && !s4(n)) i = _4(e, t, !1), o = !1;
			else {
				if (i === 2) {
					if (o = t, e.errorRecoveryDisabledLanes & o) var s = 0;
					else s = e.pendingLanes & -536870913, s = s === 0 ? s & 536870912 ? 536870912 : 0 : s;
					if (s !== 0) {
						t = s;
						e: {
							var c = e;
							i = c2;
							var l = c.current.memoizedState.isDehydrated;
							if (l && (d4(c, s).flags |= 256), (s = _4(c, s, !1)) !== 2 && s !== 6) {
								if (e2 && !l) {
									c.errorRecoveryDisabledLanes |= o, i2 |= o, i = 4;
									break e;
								}
								o = l2, l2 = i, o !== null && (l2 === null ? l2 = o : l2.push.apply(l2, o));
							}
							i = s;
						}
						if (o = !1, i !== 2) continue;
					}
				}
				if (i === 1) {
					d4(e, 0), c4(e, t, 0, !0);
					break;
				}
				e: {
					switch (r = e, o = i) {
						case 0:
						case 1: throw Error(a(345));
						case 4: if ((t & 4194048) !== t && (t & 62914560) !== t) break;
						case 6:
							c4(r, t, o2, !Ty);
							break e;
						case 2:
							l2 = null;
							break;
						case 3:
						case 5: break;
						default: throw Error(a(329));
					}
					if ((t & 62914560) === t && (i = d2 + 300 - ut(), 10 < i)) {
						if (c4(r, t, o2, !Ty), z(r, 0, !0) !== 0) break e;
						y2 = t, r.timeoutHandle = lb(o4.bind(null, r, n, l2, m2, u2, t, o2, i2, s2, Ty, o, "Throttled", -0, 0), i);
						break e;
					}
					o4(r, n, l2, m2, u2, t, o2, i2, s2, Ty, o, null, -0, 0);
				}
				break;
			}
		} while (1);
		x3(e);
	}
	function o4(e, t, n, r, i, a, o, s, c, l, u, d, f, p) {
		e.timeoutHandle = -1;
		var m = t.subtreeFlags, h = (a & 335544064) === a;
		d = null, (h || m & 8192 || (m & 16785408) == 16785408) && (d = {
			stylesheets: null,
			count: 0,
			imgCount: 0,
			imgBytes: 0,
			suspenseyImages: [],
			waitingForImages: !0,
			waitingForViewTransition: !1,
			unsuspend: hi
		}, u0 = null, gy(t, a, d), h && (m = d, h = e.containerInfo, (h = (h.nodeType === 9 ? h : h.ownerDocument).__reactViewTransition) != null && (m.count++, m.waitingForViewTransition = !0, m = f5.bind(m), h.finished.then(m, m))), m = (a & 62914560) === a ? d2 - ut() : (a & 4194048) === a ? f2 - ut() : 0, (m = u5(d, m)) !== null) ? (y2 = a, e.cancelPendingCommit = m(E4.bind(null, e, t, a, n, r, i, o, s, c, l, u, d, null, f, p)), c4(e, a, o, !l)) : E4(e, t, a, n, r, i, o, s, c, l, u, d);
	}
	function s4(e) {
		for (var t = e;;) {
			var n = t.tag;
			if ((n === 0 || n === 11 || n === 15) && t.flags & 16384 && (n = t.updateQueue) !== null && (n = n.stores) !== null) for (var r = 0; r < n.length; r++) {
				var i = n[r], a = i.getSnapshot;
				i = i.value;
				try {
					if (!ds(a(), i)) return !1;
				} catch {
					return !1;
				}
			}
			if (n = t.child, t.subtreeFlags & 16384 && n !== null) n.return = t, t = n;
			else {
				if (t === e) break;
				for (; t.sibling === null;) {
					if (t.return === null || t.return === e) return !0;
					t = t.return;
				}
				t.sibling.return = t.return, t = t.sibling;
			}
		}
		return !0;
	}
	function c4(e, t, n, r) {
		t = rn(e, t), t &= ~a2, t &= ~i2, e.suspendedLanes |= t, e.pingedLanes &= ~t, r && (e.warmLanes |= t), r = e.expirationTimes;
		for (var i = t; 0 < i;) {
			var a = 31 - St(i), o = 1 << a;
			r[a] = -1, i &= ~o;
		}
		n !== 0 && un(e, n, t);
	}
	function l4() {
		return K & 6 ? !0 : (S3(0, !1), !1);
	}
	function u4() {
		if (J !== null) {
			if (X === 0) var e = J.return;
			else e = J, pu = fu = null, em(e), ef = null, tf = 0, e = J;
			for (; e !== null;) _1(e.alternate, e), e = e.return;
			J = null;
		}
	}
	function d4(e, t) {
		var n = e.timeoutHandle;
		return n !== -1 && (e.timeoutHandle = -1, ub(n)), (n = e.cancelPendingCommit) !== null && (e.cancelPendingCommit = null, n()), y2 = 0, u4(), q = e, J = n = il(e.current, null), Y = t, X = 0, wy = null, Ty = !1, Ey = nn(e, t), e2 = !1, s2 = o2 = a2 = i2 = r2 = n2 = 0, l2 = c2 = null, u2 = !1, t2 = rn(e, t), xc(), n;
	}
	function f4(e, t) {
		U = null, F.H = ug, t === _d || t === yd ? (t = Td(), X = 3) : t === vd ? (t = Td(), X = 4) : X = t === t_ ? 8 : typeof t == "object" && t && typeof t.then == "function" ? 6 : 1, wy = t, J === null && (n2 = 1, Sg(e, fl(t, e.current)));
	}
	function p4() {
		var e = Ef.current;
		return e === null ? !0 : (Y & 4194048) === Y ? ep === null : (Y & 62914560) === Y || Y & 536870912 ? e === ep : !1;
	}
	function m4() {
		var e = F.H;
		return F.H = ug, e === null ? ug : e;
	}
	function h4() {
		var e = F.A;
		return F.A = Sy, e;
	}
	function g4() {
		n2 = 4, Ty || (Y & 4194048) !== Y && Ef.current !== null || (Ey = !0), !(r2 & 0x7ffffff) && !(i2 & 0x7ffffff) || q === null || c4(q, Y, o2, !1);
	}
	function _4(e, t, n) {
		var r = K;
		K |= 2;
		var i = m4(), a = h4();
		(q !== e || Y !== t) && (m2 = null, d4(e, t)), t = !1;
		var o = n2;
		e: do
			try {
				if (X !== 0 && J !== null) {
					var s = J, c = wy;
					switch (X) {
						case 8:
							u4(), o = 6;
							break e;
						case 3:
						case 2:
						case 9:
						case 6:
							Ef.current === null && (t = !0);
							var l = X;
							if (X = 0, wy = null, C4(e, s, c, l), n && Ey) {
								o = 0;
								break e;
							}
							break;
						default: l = X, X = 0, wy = null, C4(e, s, c, l);
					}
				}
				v4(), o = n2;
				break;
			} catch (t) {
				f4(e, t);
			}
		while (1);
		return t && e.shellSuspendCounter++, pu = fu = null, K = r, F.H = i, F.A = a, J === null && (q = null, Y = 0, xc()), o;
	}
	function v4() {
		for (; J !== null;) x4(J);
	}
	function y4(e, t) {
		var n = K;
		K |= 2;
		var r = m4(), i = h4();
		q !== e || Y !== t ? (m2 = null, p2 = ut() + 500, d4(e, t)) : Ey = nn(e, t);
		e: do
			try {
				if (X !== 0 && J !== null) {
					t = J;
					var o = wy;
					t: switch (X) {
						case 1:
							X = 0, wy = null, C4(e, t, o, 1);
							break;
						case 2:
						case 9:
							if (xd(o)) {
								X = 0, wy = null, S4(t);
								break;
							}
							t = function() {
								X !== 2 && X !== 9 || q !== e || (X = 7), x3(e);
							}, o.then(t, t);
							break e;
						case 3:
							X = 7;
							break e;
						case 4:
							X = 5;
							break e;
						case 7:
							xd(o) ? (X = 0, wy = null, S4(t)) : (X = 0, wy = null, C4(e, t, o, 7));
							break;
						case 5:
							var s = null;
							switch (J.tag) {
								case 26: s = J.memoizedState;
								case 5:
								case 27:
									var c = J;
									if (s ? a5(s) : c.stateNode.complete) {
										X = 0, wy = null;
										var l = c.sibling;
										if (l !== null) J = l;
										else {
											var u = c.return;
											u === null ? J = null : (J = u, w4(u));
										}
										break t;
									}
							}
							X = 0, wy = null, C4(e, t, o, 5);
							break;
						case 6:
							X = 0, wy = null, C4(e, t, o, 6);
							break;
						case 8:
							u4(), n2 = 6;
							break e;
						default: throw Error(a(462));
					}
				}
				b4();
				break;
			} catch (t) {
				f4(e, t);
			}
		while (1);
		return pu = fu = null, F.H = r, F.A = i, K = n, J === null ? (q = null, Y = 0, xc(), n2) : 0;
	}
	function b4() {
		for (; J !== null && !lt();) x4(J);
	}
	function x4(e) {
		var t = c1(e.alternate, e, t2);
		e.memoizedProps = e.pendingProps, t === null ? w4(e) : J = t;
	}
	function S4(e) {
		var t = e, n = t.alternate;
		switch (t.tag) {
			case 15:
			case 0:
				t = h_(n, t, t.pendingProps, t.type, void 0, Y);
				break;
			case 11:
				t = h_(n, t, t.pendingProps, t.type.render, t.ref, Y);
				break;
			case 5:
				em(t);
				var r = t;
				r === eu && (H ? (ou(r), r.tag === 5 && r.stateNode != null && (V = r.stateNode)) : (ou(r), H = !0));
			default: _1(n, t), t = J = al(t, t2), t = c1(n, t, t2);
		}
		e.memoizedProps = e.pendingProps, t === null ? w4(e) : J = t;
	}
	function C4(e, t, n, r) {
		pu = fu = null, em(t), ef = null, tf = 0;
		var i = t.return;
		try {
			if (e_(e, i, t, n, Y)) {
				n2 = 1, Sg(e, fl(n, e.current)), J = null;
				return;
			}
		} catch (t) {
			if (i !== null) throw J = i, t;
			n2 = 1, Sg(e, fl(n, e.current)), J = null;
			return;
		}
		t.flags & 32768 ? (H || r === 1 ? e = !0 : Ey || Y & 536870912 ? e = !1 : (Ty = e = !0, (r === 2 || r === 9 || r === 3 || r === 6) && (r = Ef.current) !== null && r.tag === 13 && (r.flags |= 16384)), T4(t, e)) : w4(t);
	}
	function w4(e) {
		var t = e;
		do {
			if (t.flags & 32768) {
				T4(t, Ty);
				return;
			}
			e = t.return;
			var n = h1(t.alternate, t, t2);
			if (n !== null) {
				J = n;
				return;
			}
			if ((t = t.sibling) !== null) {
				J = t;
				return;
			}
			J = t = e;
		} while (t !== null);
		n2 === 0 && (n2 = 5);
	}
	function T4(e, t) {
		do {
			var n = g1(e.alternate, e);
			if (n !== null) {
				n.flags &= 32767, J = n;
				return;
			}
			if ((n = e.return) !== null && (n.flags |= 32768, n.subtreeFlags = 0, n.deletions = null), !t && (e = e.sibling) !== null) {
				J = e;
				return;
			}
			J = e = n;
		} while (e !== null);
		n2 = 6, J = null;
	}
	function E4(e, t, n, r, i, o, s, c, l, u, d, f) {
		e.cancelPendingCommit = null;
		do
			s3();
		while (g2 !== 0);
		if (K & 6) throw Error(a(327));
		if (t !== null) {
			if (t === e.current) throw Error(a(177));
			e === q && (J = q = null, Y = 0), v2 = t, _2 = e, y2 = n, x2 = i, S2 = r, e3(e, t, n, s, c, l, f);
		}
	}
	function e3(e, t, n, r, i, a, o) {
		var s = t.lanes | t.childLanes;
		if (b2 = s, s |= bc, ln(e, n, s, r, i, a), w2 = null, (n & 335544064) === n ? (T2 = function(e) {
			var t = e.transitionTypes;
			return e.transitionTypes = null, t;
		}(e), r = 10262) : (T2 = null, r = 10256), (t.subtreeFlags & r) !== 0 || (t.flags & r) !== 0 ? (e.callbackNode = null, e.callbackPriority = 0, function(e, t) {
			return st(e, t);
		}(mt, function() {
			return c3(), null;
		})) : (e.callbackNode = null, e.callbackPriority = 0), l0 = !1, r = !!(t.flags & 13878), t.subtreeFlags & 13878 || r) {
			r = F.T, F.T = null, i = I.p, I.p = 2, a = K, K |= 4;
			try {
				uv(e, t, n);
			} finally {
				K = a, I.p = i, F.T = r;
			}
		}
		g2 = 1, l0 ? C2 = Tb(o, e.containerInfo, T2, r3, i3, n3, a3, c3, t3, null, null) : (r3(), i3(), a3());
	}
	function t3(e) {
		g2 !== 0 && (0, _2.onRecoverableError)(e, { componentStack: null });
	}
	function n3() {
		g2 === 3 && (g2 = 0, iy(v2, _2), g2 = 4);
	}
	function r3() {
		if (g2 === 1) {
			g2 = 0;
			var e = _2, t = v2, n = y2, r = !!(t.flags & 13878);
			if (t.subtreeFlags & 13878 || r) {
				r = F.T, F.T = null;
				var i = I.p;
				I.p = 2;
				var a = K;
				K |= 4;
				try {
					sv = cv = !1, ey(t, e, n), n = nb;
					var o = _s(e.containerInfo), s = n.focusedElem, c = n.selectionRange;
					if (o !== s && s && s.ownerDocument && gs(s.ownerDocument.documentElement, s)) {
						if (c !== null && vs(s)) {
							var l = c.start, u = c.end;
							if (u === void 0 && (u = l), "selectionStart" in s) s.selectionStart = l, s.selectionEnd = Math.min(u, s.value.length);
							else {
								var d = s.ownerDocument || document, f = d && d.defaultView || window;
								if (f.getSelection) {
									var p = f.getSelection(), m = s.textContent.length, h = Math.min(c.start, m), g = c.end === void 0 ? h : Math.min(c.end, m);
									!p.extend && h > g && (o = g, g = h, h = o);
									var _ = hs(s, h), v = hs(s, g);
									if (_ && v && (p.rangeCount !== 1 || p.anchorNode !== _.node || p.anchorOffset !== _.offset || p.focusNode !== v.node || p.focusOffset !== v.offset)) {
										var y = d.createRange();
										y.setStart(_.node, _.offset), p.removeAllRanges(), h > g ? (p.addRange(y), p.extend(v.node, v.offset)) : (y.setEnd(v.node, v.offset), p.addRange(y));
									}
								}
							}
						}
						for (d = [], p = s; p = p.parentNode;) p.nodeType === 1 && d.push({
							element: p,
							left: p.scrollLeft,
							top: p.scrollTop
						});
						for (typeof s.focus == "function" && s.focus(), s = 0; s < d.length; s++) {
							var b = d[s];
							b.element.scrollLeft = b.left, b.element.scrollTop = b.top;
						}
					}
					T5 = !!tb, nb = tb = null;
				} finally {
					K = a, I.p = i, F.T = r;
				}
			}
			e.current = t, g2 = 2;
		}
	}
	function i3() {
		if (g2 === 2) {
			g2 = 0;
			var e = _2, t = v2, n = !!(t.flags & 8772);
			if (t.subtreeFlags & 8772 || n) {
				n = F.T, F.T = null;
				var r = I.p;
				I.p = 2;
				var i = K;
				K |= 4;
				try {
					fv(e, t.alternate, t);
				} finally {
					K = i, I.p = r, F.T = n;
				}
			}
			g2 = 3;
		}
	}
	function a3() {
		if (g2 === 4 || g2 === 3) {
			g2 = 0;
			var e = C2;
			C2 = null, R();
			var t = _2, n = v2, r = y2, i = S2, a = (r & 335544064) === r ? 10262 : 10256;
			if ((n.subtreeFlags & a) !== 0 || (n.flags & a) !== 0 ? g2 = 5 : (g2 = 0, v2 = _2 = null, o3(t, t.pendingLanes)), (a = t.pendingLanes) === 0 && (h2 = null), mn(r), n = n.stateNode, bt && typeof bt.onCommitFiberRoot == "function") try {
				bt.onCommitFiberRoot(yt, n, void 0, (n.current.flags & 128) == 128);
			} catch {}
			if (i !== null) {
				n = F.T, a = I.p, I.p = 2, F.T = null;
				try {
					for (var o = t.onRecoverableError, s = 0; s < i.length; s++) {
						var c = i[s];
						o(c.value, { componentStack: c.stack });
					}
				} finally {
					F.T = n, I.p = a;
				}
			}
			if (i = w2, o = T2, T2 = null, i !== null && (w2 = null, o === null && (o = []), e !== null)) for (c = 0; c < i.length; c++) (n = (0, i[c])(o)) !== void 0 && e.finished.finally(n);
			y2 & 3 && s3(), x3(t), a = t.pendingLanes, r & 261930 && a & 42 ? t === e4 ? E2++ : (E2 = 0, e4 = t) : (E2 = 0, e4 = null), S3(0, !1);
		}
	}
	function o3(e, t) {
		(e.pooledCacheLanes &= t) === 0 && (t = e.pooledCache) != null && (e.pooledCache = null, nd(t));
	}
	function s3() {
		return C2 !== null && (C2.skipTransition(), C2 = null), r3(), i3(), a3(), c3();
	}
	function c3() {
		if (g2 !== 5) return !1;
		var e = _2, t = b2;
		b2 = 0;
		var n = mn(y2), r = F.T, i = I.p;
		try {
			I.p = 32 > n ? 32 : n, F.T = null, n = x2, x2 = null;
			var o = _2, s = y2;
			if (g2 = 0, v2 = _2 = null, y2 = 0, K & 6) throw Error(a(331));
			var c = K;
			if (K |= 4, yy(o.current), dy(o, o.current, s, n), K = c, S3(0, !1), bt && typeof bt.onPostCommitFiberRoot == "function") try {
				bt.onPostCommitFiberRoot(yt, o);
			} catch {}
			return !0;
		} finally {
			I.p = i, F.T = r, o3(e, t);
		}
	}
	function l3(e, t, n) {
		t = fl(n, t), t = wg(e.stateNode, t, 2), (e = pf(e, t, 2)) !== null && (cn(e, 2), x3(e));
	}
	function Z(e, t, n) {
		if (e.tag === 3) l3(e, e, n);
		else for (; t !== null;) {
			if (t.tag === 3) {
				l3(t, e, n);
				break;
			}
			if (t.tag === 1) {
				var r = t.stateNode;
				if (typeof t.type.getDerivedStateFromError == "function" || typeof r.componentDidCatch == "function" && (h2 === null || !h2.has(r))) {
					e = fl(n, e), n = Tg(2), (r = pf(t, n, 2)) !== null && (Eg(n, r, t, e), cn(r, 2), x3(r));
					break;
				}
			}
			t = t.return;
		}
	}
	function u3(e, t, n) {
		var r = e.pingCache;
		if (r === null) {
			r = e.pingCache = new Cy();
			var i = /* @__PURE__ */ new Set();
			r.set(t, i);
		} else (i = r.get(t)) === void 0 && (i = /* @__PURE__ */ new Set(), r.set(t, i));
		i.has(n) || (e2 = !0, i.add(n), e = d3.bind(null, e, t, n), t.then(e, e));
	}
	function d3(e, t, n) {
		var r = e.pingCache;
		r !== null && r.delete(t), e.pingedLanes |= e.suspendedLanes & n, e.warmLanes &= ~n, q === e && (Y & n) === n && (n2 === 4 || n2 === 3 && (Y & 62914560) === Y && 300 > ut() - d2 ? K & 2 ? a2 |= n : d4(e, 0) : a2 |= n, s2 === Y && (s2 = 0)), x3(e);
	}
	function f3(e, t) {
		t === 0 && (t = on()), (e = wc(e, t)) !== null && (cn(e, t), x3(e));
	}
	function p3(e) {
		var t = e.memoizedState, n = 0;
		t !== null && (n = t.retryLane), f3(e, n);
	}
	function m3(e, t) {
		var n = 0;
		switch (e.tag) {
			case 31:
			case 13:
				var r = e.stateNode, i = e.memoizedState;
				i !== null && (n = i.retryLane);
				break;
			case 19:
				r = e.stateNode;
				break;
			case 22:
				r = e.stateNode._retryCache;
				break;
			default: throw Error(a(314));
		}
		r !== null && r.delete(t), f3(e, n);
	}
	var h3 = null, g3 = null, _3 = !1, v3 = !1, y3 = !1, b3 = 0;
	function x3(e) {
		e !== g3 && e.next === null && (g3 === null ? h3 = g3 = e : g3 = g3.next = e), v3 = !0, _3 || (_3 = !0, pb(function() {
			K & 6 ? st(ft, C3) : w3();
		}));
	}
	function S3(e, t) {
		if (!y3 && v3) {
			y3 = !0;
			do
				for (var n = !1, r = h3; r !== null;) {
					if (!t) {
						if (e !== 0) {
							var i = r.pendingLanes;
							if (i === 0) var a = 0;
							else {
								var o = r.suspendedLanes, s = r.pingedLanes;
								a = (1 << 31 - St(42 | e) + 1) - 1, a &= i & ~(o & ~s), a = a & 0xc000095 ? a & 0xc000095 | 1 : a ? a | 2 : 0;
							}
							a !== 0 && (n = !0, e6(r, a));
						} else a = Y, !((a = z(r, r === q ? a : 0, r.cancelPendingCommit !== null || r.timeoutHandle !== -1)) & 3) || nn(r, a) || (n = !0, e6(r, a));
					}
					r = r.next;
				}
			while (n);
			y3 = !1;
		}
	}
	function C3() {
		w3();
	}
	function w3() {
		v3 = _3 = !1;
		var e = 0;
		b3 !== 0 && function() {
			var e = window.event;
			return e && e.type === "popstate" ? e !== cb && (cb = e, !0) : (cb = null, !1);
		}() && (e = b3);
		for (var t = ut(), n = null, r = h3; r !== null;) {
			var i = r.next, a = T3(r, t);
			a === 0 ? (r.next = null, n === null ? h3 = i : n.next = i, i === null && (g3 = n)) : (n = r, (e !== 0 || a & 3) && (v3 = !0)), r = i;
		}
		g2 !== 0 && g2 !== 5 || S3(e, !1), b3 !== 0 && (b3 = 0);
	}
	function T3(e, t) {
		for (var n = e.suspendedLanes, r = e.pingedLanes, i = e.expirationTimes, a = e.pendingLanes & -62914561; 0 < a;) {
			var o = 31 - St(a), s = 1 << o, c = i[o];
			c === -1 ? ((s & n) === 0 || (s & r) !== 0) && (i[o] = an(s, t)) : c <= t && (e.expiredLanes |= s), a &= ~s;
		}
		if (t = q, n = Y, n = z(e, e === t ? n : 0, e.cancelPendingCommit !== null || e.timeoutHandle !== -1), r = e.callbackNode, n === 0 || e === t && (X === 2 || X === 9) || e.cancelPendingCommit !== null) return r !== null && r !== null && ct(r), e.callbackNode = null, e.callbackPriority = 0;
		if (!(n & 3) || nn(e, n)) {
			if ((t = n & -n) === e.callbackPriority) return t;
			switch (r !== null && ct(r), mn(n)) {
				case 2:
				case 8:
					n = pt;
					break;
				case 32:
					n = mt;
					break;
				case 268435456:
					n = gt;
					break;
				default: n = mt;
			}
			return r = E3.bind(null, e), n = st(n, r), e.callbackPriority = t, e.callbackNode = n, t;
		}
		return r !== null && r !== null && ct(r), e.callbackPriority = 2, e.callbackNode = null, 2;
	}
	function E3(e, t) {
		if (g2 !== 0 && g2 !== 5) return e.callbackNode = null, e.callbackPriority = 0, null;
		var n = e.callbackNode;
		if (s3() && e.callbackNode !== n) return null;
		var r = Y;
		return (r = z(e, e === q ? r : 0, e.cancelPendingCommit !== null || e.timeoutHandle !== -1)) === 0 ? null : (a4(e, r, t), T3(e, ut()), e.callbackNode != null && e.callbackNode === n ? E3.bind(null, e) : null);
	}
	function e6(e, t) {
		if (s3()) return null;
		a4(e, t, !0);
	}
	function t6() {
		if (b3 === 0) {
			var e = sd;
			e === 0 && (e = Tt, !((Tt <<= 1) & 261888) && (Tt = 256)), b3 = e;
		}
		return b3;
	}
	function n6(e) {
		return e == null || typeof e == "symbol" || typeof e == "boolean" ? null : typeof e == "function" ? e : mi(e);
	}
	function r6(e, t, n, r, i) {
		if (t === "submit" && n && n.stateNode === i) {
			var a = n6((i[yn] || null).action), o = r.submitter;
			o && (t = (t = o[yn] || null) ? n6(t.formAction) : o.getAttribute("formAction")) !== null && (a = t, o = null);
			var s = new la("action", "action", null, r, i);
			e.push({
				event: s,
				listeners: [{
					instance: null,
					listener: function() {
						if (r.defaultPrevented) {
							if (b3 !== 0) {
								var e = new FormData(i, o);
								Ch(n, {
									pending: !0,
									data: e,
									method: i.method,
									action: a
								}, null, e);
							}
						} else typeof a == "function" && (s.preventDefault(), e = new FormData(i, o), Ch(n, {
							pending: !0,
							data: e,
							method: i.method,
							action: a
						}, a, e));
					},
					currentTarget: i
				}]
			});
		}
	}
	for (var i6 = 0; i6 < dc.length; i6++) {
		var a6 = dc[i6];
		fc(a6.toLowerCase(), "on" + (a6[0].toUpperCase() + a6.slice(1)));
	}
	fc(rc, "onAnimationEnd"), fc(ic, "onAnimationIteration"), fc(ac, "onAnimationStart"), fc("dblclick", "onDoubleClick"), fc("focusin", "onFocus"), fc("focusout", "onBlur"), fc(oc, "onTransitionRun"), fc(sc, "onTransitionStart"), fc(cc, "onTransitionCancel"), fc(lc, "onTransitionEnd"), dr("onMouseEnter", ["mouseout", "mouseover"]), dr("onMouseLeave", ["mouseout", "mouseover"]), dr("onPointerEnter", ["pointerout", "pointerover"]), dr("onPointerLeave", ["pointerout", "pointerover"]), lr("onChange", "change click focusin focusout input keydown keyup selectionchange".split(" ")), lr("onSelect", "focusout contextmenu dragend focusin keydown keyup mousedown mouseup selectionchange".split(" ")), lr("onBeforeInput", [
		"compositionend",
		"keypress",
		"textInput",
		"paste"
	]), lr("onCompositionEnd", "compositionend focusout keydown keypress keyup mousedown".split(" ")), lr("onCompositionStart", "compositionstart focusout keydown keypress keyup mousedown".split(" ")), lr("onCompositionUpdate", "compositionupdate focusout keydown keypress keyup mousedown".split(" "));
	var o6 = "abort canplay canplaythrough durationchange emptied encrypted ended error loadeddata loadedmetadata loadstart pause play playing progress ratechange resize seeked seeking stalled suspend timeupdate volumechange waiting".split(" "), s6 = new Set("beforetoggle cancel close invalid load scroll scrollend toggle".split(" ").concat(o6));
	function c6(e, t) {
		t = !!(t & 4);
		for (var n = 0; n < e.length; n++) {
			var r = e[n], i = r.event;
			r = r.listeners;
			e: {
				var a = void 0;
				if (t) for (var o = r.length - 1; 0 <= o; o--) {
					var s = r[o], c = s.instance, l = s.currentTarget;
					if (s = s.listener, c !== a && i.isPropagationStopped()) break e;
					a = s, i.currentTarget = l;
					try {
						a(i);
					} catch (e) {
						_c(e);
					}
					i.currentTarget = null, a = c;
				}
				else for (o = 0; o < r.length; o++) {
					if (s = r[o], c = s.instance, l = s.currentTarget, s = s.listener, c !== a && i.isPropagationStopped()) break e;
					a = s, i.currentTarget = l;
					try {
						a(i);
					} catch (e) {
						_c(e);
					}
					i.currentTarget = null, a = c;
				}
			}
		}
	}
	function Q(e, t) {
		var n = t[xn];
		n === void 0 && (n = t[xn] = /* @__PURE__ */ new Set());
		var r = e + "__bubble";
		n.has(r) || (f6(t, e, 2, !1), n.add(r));
	}
	function l6(e, t, n) {
		var r = 0;
		t && (r |= 4), f6(n, e, r, t);
	}
	var u6 = "_reactListening" + Math.random().toString(36).slice(2);
	function d6(e) {
		if (!e[u6]) {
			e[u6] = !0, sr.forEach(function(t) {
				t !== "selectionchange" && (s6.has(t) || l6(t, !1, e), l6(t, !0, e));
			});
			var t = e.nodeType === 9 ? e : e.ownerDocument;
			t === null || t[u6] || (t[u6] = !0, l6("selectionchange", !1, t));
		}
	}
	function f6(e, t, n, r) {
		switch (a7(t)) {
			case 2:
				var i = E5;
				break;
			case 8:
				i = e7;
				break;
			default: i = t7;
		}
		n = i.bind(null, t, n, e), i = void 0, !Ti || t !== "touchstart" && t !== "touchmove" && t !== "wheel" || (i = !0), r ? i === void 0 ? e.addEventListener(t, n, !0) : e.addEventListener(t, n, {
			capture: !0,
			passive: i
		}) : i === void 0 ? e.addEventListener(t, n, !1) : e.addEventListener(t, n, { passive: i });
	}
	function p6(e, t, n, r, i) {
		var a = r;
		if (!(t & 1) && !(t & 2) && r !== null) e: for (;;) {
			if (r === null) return;
			var s = r.tag;
			if (s === 3 || s === 4) {
				var c = r.stateNode.containerInfo;
				if (c === i) break;
				if (s === 4) for (s = r.return; s !== null;) {
					var l = s.tag;
					if ((l === 3 || l === 4) && s.stateNode.containerInfo === i) return;
					s = s.return;
				}
				for (; c !== null;) {
					if ((s = tr(c)) === null) return;
					if ((l = s.tag) === 5 || l === 6 || l === 26 || l === 27) {
						r = a = s;
						continue e;
					}
					c = c.parentNode;
				}
			}
			r = r.return;
		}
		Si(function() {
			var r = a, i = _i(n), s = [];
			e: {
				var c = uc.get(e);
				if (c !== void 0) {
					var l = la, u = e;
					switch (e) {
						case "keypress": if (ia(n) === 0) break e;
						case "keydown":
						case "keyup":
							l = eo;
							break;
						case "focusin":
							u = "focus", l = va;
							break;
						case "focusout":
							u = "blur", l = va;
							break;
						case "beforeblur":
						case "afterblur":
							l = va;
							break;
						case "click": if (n.button === 2) break e;
						case "auxclick":
						case "dblclick":
						case "mousedown":
						case "mousemove":
						case "mouseup":
						case "mouseout":
						case "mouseover":
						case "contextmenu":
							l = ga;
							break;
						case "drag":
						case "dragend":
						case "dragenter":
						case "dragexit":
						case "dragleave":
						case "dragover":
						case "dragstart":
						case "drop":
							l = _a;
							break;
						case "touchcancel":
						case "touchend":
						case "touchmove":
						case "touchstart":
							l = ro;
							break;
						case rc:
						case ic:
						case ac:
							l = ya;
							break;
						case lc:
							l = io;
							break;
						case "scroll":
						case "scrollend":
							l = da;
							break;
						case "wheel":
							l = ao;
							break;
						case "copy":
						case "cut":
						case "paste":
							l = ba;
							break;
						case "gotpointercapture":
						case "lostpointercapture":
						case "pointercancel":
						case "pointerdown":
						case "pointermove":
						case "pointerout":
						case "pointerover":
						case "pointerup":
							l = to;
							break;
						case "submit":
							l = no;
							break;
						case "toggle":
						case "beforetoggle": l = oo;
					}
					var d = !!(t & 4), f = !d && (e === "scroll" || e === "scrollend"), p = d ? c === null ? null : c + "Capture" : c;
					d = [];
					for (var m = r, h; m !== null;) {
						var g = m;
						if (h = g.stateNode, (g = g.tag) !== 5 && g !== 26 && g !== 27 || h === null || p === null || (g = Ci(m, p)) != null && d.push(m6(m, g, h)), f) break;
						m = m.return;
					}
					0 < d.length && (c = new l(c, u, null, n, i), s.push({
						event: c,
						listeners: d
					}));
				}
			}
			if (!(t & 7)) {
				e: {
					if (l = e === "mouseover" || e === "pointerover", c = e === "mouseout" || e === "pointerout", l && n !== gi && (u = n.relatedTarget || n.fromElement) && (tr(u) || u[bn])) break e;
					(c || l) && (u = i.window === i ? i : (l = i.ownerDocument) ? l.defaultView || l.parentWindow : window, c ? (l = n.relatedTarget || n.toElement, c = r, (l = l ? tr(l) : null) !== null && (f = o(l), d = l.tag, l !== f || d !== 5 && d !== 27 && d !== 6) && (l = null)) : (c = null, l = r), c !== l && (d = ga, g = "onMouseLeave", p = "onMouseEnter", m = "mouse", (e === "pointerout" || e === "pointerover") && (d = to, g = "onPointerLeave", p = "onPointerEnter", m = "pointer"), f = c == null ? u : rr(c), h = l == null ? u : rr(l), u = new d(g, m + "leave", c, n, i), u.target = f, u.relatedTarget = h, g = null, tr(i) === r && (d = new d(p, m + "enter", l, n, i), d.target = h, d.relatedTarget = f, g = d), f = g, d = c && l ? C(c, l, g6) : null, c !== null && _6(s, u, c, d, !1), l !== null && f !== null && _6(s, f, l, d, !0)));
				}
				e: {
					if (c = r ? rr(r) : window, (l = c.nodeName && c.nodeName.toLowerCase()) === "select" || l === "input" && c.type === "file") var _ = es;
					else if (xo(c)) {
						if (ts) _ = us;
						else {
							_ = cs;
							var v = ss;
						}
					} else !(l = c.nodeName) || l.toLowerCase() !== "input" || c.type !== "checkbox" && c.type !== "radio" ? r && di(r.elementType) && (_ = es) : _ = ls;
					if (_ &&= _(e, r)) {
						So(s, _, n, i);
						break e;
					}
					v && v(e, c, r);
				}
				switch (v = r ? rr(r) : window, e) {
					case "focusin":
						(xo(v) || v.contentEditable === "true") && (bs = v, xs = r, Ss = null);
						break;
					case "focusout":
						Ss = xs = bs = null;
						break;
					case "mousedown":
						Cs = !0;
						break;
					case "contextmenu":
					case "mouseup":
					case "dragend":
						Cs = !1, ws(s, n, i);
						break;
					case "selectionchange": if (ys) break;
					case "keydown":
					case "keyup": ws(s, n, i);
				}
				var y;
				if (co) e: {
					switch (e) {
						case "compositionstart":
							var b = "onCompositionStart";
							break e;
						case "compositionend":
							b = "onCompositionEnd";
							break e;
						case "compositionupdate":
							b = "onCompositionUpdate";
							break e;
					}
					b = void 0;
				}
				else _o ? ho(e, n) && (b = "onCompositionEnd") : e === "keydown" && n.keyCode === 229 && (b = "onCompositionStart");
				b && (fo && n.locale !== "ko" && (_o || b !== "onCompositionStart" ? b === "onCompositionEnd" && _o && (y = ra()) : (ea = i, ta = "value" in ea ? ea.value : ea.textContent, _o = !0)), v = h6(r, b), 0 < v.length && (b = new xa(b, e, null, n, i), s.push({
					event: b,
					listeners: v
				}), (y || (y = go(n)) !== null) && (b.data = y))), (y = uo ? vo(e, n) : yo(e, n)) && (b = h6(r, "onBeforeInput"), 0 < b.length && (v = new xa("onBeforeInput", "beforeinput", null, n, i), s.push({
					event: v,
					listeners: b
				}), v.data = y)), r6(s, e, r, n, i);
			}
			c6(s, t);
		});
	}
	function m6(e, t, n) {
		return {
			instance: e,
			listener: t,
			currentTarget: n
		};
	}
	function h6(e, t) {
		for (var n = t + "Capture", r = []; e !== null;) {
			var i = e, a = i.stateNode;
			if ((i = i.tag) !== 5 && i !== 26 && i !== 27 || a === null || ((i = Ci(e, n)) != null && r.unshift(m6(e, i, a)), (i = Ci(e, t)) != null && r.push(m6(e, i, a))), e.tag === 3) return r;
			e = e.return;
		}
		return [];
	}
	function g6(e) {
		if (e === null) return null;
		do
			e = e.return;
		while (e && e.tag !== 5 && e.tag !== 27);
		return e || null;
	}
	function _6(e, t, n, r, i) {
		for (var a = t._reactName, o = []; n !== null && n !== r;) {
			var s = n, c = s.alternate, l = s.stateNode;
			if (s = s.tag, c !== null && c === r) break;
			s !== 5 && s !== 26 && s !== 27 || l === null || (c = l, i ? (l = Ci(n, a)) != null && o.unshift(m6(n, l, c)) : i || (l = Ci(n, a)) != null && o.push(m6(n, l, c))), n = n.return;
		}
		o.length !== 0 && e.push({
			event: t,
			listeners: o
		});
	}
	var v6 = /\r\n?/g, y6 = /\u0000|\uFFFD/g;
	function b6(e) {
		return (typeof e == "string" ? e : "" + e).replace(v6, "\n").replace(y6, "");
	}
	function x6(e, t) {
		return t = b6(t), b6(e) === t;
	}
	function $(e, t, n, r, i, o) {
		switch (n) {
			case "children":
				if (typeof r == "string") t === "body" || t === "textarea" && r === "" || si(e, r);
				else if (typeof r == "number" || typeof r == "bigint") t !== "body" && si(e, "" + r);
				else return;
				break;
			case "className":
				yr(e, "class", r);
				break;
			case "tabIndex":
				yr(e, "tabindex", r);
				break;
			case "dir":
			case "role":
			case "viewBox":
			case "width":
			case "height":
				yr(e, n, r);
				break;
			case "style":
				ui(e, r, o);
				return;
			case "data": if (t !== "object") {
				yr(e, "data", r);
				break;
			}
			case "src":
			case "href":
				if (r === "" && (t !== "a" || n !== "href") || r == null || typeof r == "function" || typeof r == "symbol" || typeof r == "boolean") {
					e.removeAttribute(n);
					break;
				}
				r = mi(r), e.setAttribute(n, r);
				break;
			case "action":
			case "formAction":
				if (typeof r == "function") {
					e.setAttribute(n, "javascript:throw new Error('A React form was unexpectedly submitted. If you called form.submit() manually, consider using form.requestSubmit() instead. If you\\'re trying to use event.stopPropagation() in a submit event handler, consider also calling event.preventDefault().')");
					break;
				}
				if (typeof o == "function" && (n === "formAction" ? (t !== "input" && $(e, t, "name", i.name, i, null), $(e, t, "formEncType", i.formEncType, i, null), $(e, t, "formMethod", i.formMethod, i, null), $(e, t, "formTarget", i.formTarget, i, null)) : ($(e, t, "encType", i.encType, i, null), $(e, t, "method", i.method, i, null), $(e, t, "target", i.target, i, null))), r == null || typeof r == "symbol" || typeof r == "boolean") {
					e.removeAttribute(n);
					break;
				}
				r = mi(r), e.setAttribute(n, r);
				break;
			case "onClick":
				r != null && (e.onclick = hi);
				return;
			case "onScroll":
				r != null && Q("scroll", e);
				return;
			case "onScrollEnd":
				r != null && Q("scrollend", e);
				return;
			case "dangerouslySetInnerHTML":
				if (r != null) {
					if (typeof r != "object" || !("__html" in r)) throw Error(a(61));
					if ((n = r.__html) != null) {
						if (i.children != null) throw Error(a(60));
						o?.__html !== n && (e.innerHTML = n);
					}
				}
				break;
			case "multiple":
				e.multiple = r && typeof r != "function" && typeof r != "symbol";
				break;
			case "muted":
				e.muted = r && typeof r != "function" && typeof r != "symbol";
				break;
			case "suppressContentEditableWarning":
			case "suppressHydrationWarning":
			case "defaultValue":
			case "defaultChecked":
			case "innerHTML":
			case "ref":
			case "autoFocus": break;
			case "xlinkHref":
				if (r == null || typeof r == "function" || typeof r == "boolean" || typeof r == "symbol") {
					e.removeAttribute("xlink:href");
					break;
				}
				n = mi(r), e.setAttributeNS("http://www.w3.org/1999/xlink", "xlink:href", n);
				break;
			case "contentEditable":
			case "spellCheck":
			case "draggable":
			case "value":
			case "autoReverse":
			case "externalResourcesRequired":
			case "focusable":
			case "preserveAlpha":
				r != null && typeof r != "function" && typeof r != "symbol" ? e.setAttribute(n, r) : e.removeAttribute(n);
				break;
			case "inert":
			case "allowFullScreen":
			case "async":
			case "autoPlay":
			case "controls":
			case "credentialless":
			case "default":
			case "defer":
			case "disabled":
			case "disablePictureInPicture":
			case "disableRemotePlayback":
			case "formNoValidate":
			case "hidden":
			case "loop":
			case "noModule":
			case "noValidate":
			case "open":
			case "playsInline":
			case "readOnly":
			case "required":
			case "reversed":
			case "scoped":
			case "seamless":
			case "itemScope":
				r && typeof r != "function" && typeof r != "symbol" ? e.setAttribute(n, "") : e.removeAttribute(n);
				break;
			case "capture":
			case "download":
				!0 === r ? e.setAttribute(n, "") : !1 !== r && r != null && typeof r != "function" && typeof r != "symbol" ? e.setAttribute(n, r) : e.removeAttribute(n);
				break;
			case "cols":
			case "rows":
			case "size":
			case "span":
				r != null && typeof r != "function" && typeof r != "symbol" && !isNaN(r) && 1 <= r ? e.setAttribute(n, r) : e.removeAttribute(n);
				break;
			case "rowSpan":
			case "start":
				r == null || typeof r == "function" || typeof r == "symbol" || isNaN(r) ? e.removeAttribute(n) : e.setAttribute(n, r);
				break;
			case "popover":
				Q("beforetoggle", e), Q("toggle", e), vr(e, "popover", r);
				break;
			case "xlinkActuate":
				br(e, "http://www.w3.org/1999/xlink", "xlink:actuate", r);
				break;
			case "xlinkArcrole":
				br(e, "http://www.w3.org/1999/xlink", "xlink:arcrole", r);
				break;
			case "xlinkRole":
				br(e, "http://www.w3.org/1999/xlink", "xlink:role", r);
				break;
			case "xlinkShow":
				br(e, "http://www.w3.org/1999/xlink", "xlink:show", r);
				break;
			case "xlinkTitle":
				br(e, "http://www.w3.org/1999/xlink", "xlink:title", r);
				break;
			case "xlinkType":
				br(e, "http://www.w3.org/1999/xlink", "xlink:type", r);
				break;
			case "xmlBase":
				br(e, "http://www.w3.org/XML/1998/namespace", "xml:base", r);
				break;
			case "xmlLang":
				br(e, "http://www.w3.org/XML/1998/namespace", "xml:lang", r);
				break;
			case "xmlSpace":
				br(e, "http://www.w3.org/XML/1998/namespace", "xml:space", r);
				break;
			case "is":
				vr(e, "is", r);
				break;
			case "innerText":
			case "textContent": return;
			default: if (!(2 < n.length) || n[0] !== "o" && n[0] !== "O" || n[1] !== "n" && n[1] !== "N") n = fi.get(n) || n, vr(e, n, r);
			else return;
		}
		B = !0;
	}
	function S6(e, t, n, r, i, o) {
		switch (n) {
			case "style":
				ui(e, r, o);
				return;
			case "dangerouslySetInnerHTML":
				if (r != null) {
					if (typeof r != "object" || !("__html" in r)) throw Error(a(61));
					if ((n = r.__html) != null) {
						if (i.children != null) throw Error(a(60));
						o?.__html !== n && (e.innerHTML = n);
					}
				}
				break;
			case "children":
				if (typeof r == "string") si(e, r);
				else if (typeof r == "number" || typeof r == "bigint") si(e, "" + r);
				else return;
				break;
			case "onScroll":
				r != null && Q("scroll", e);
				return;
			case "onScrollEnd":
				r != null && Q("scrollend", e);
				return;
			case "onClick":
				r != null && (e.onclick = hi);
				return;
			case "suppressContentEditableWarning":
			case "suppressHydrationWarning":
			case "innerHTML":
			case "ref":
			case "innerText":
			case "textContent": return;
			default:
				if (!cr.hasOwnProperty(n)) e: {
					if (n[0] === "o" && n[1] === "n" && (i = n.endsWith("Capture"), o = n.slice(2, i ? n.length - 7 : void 0), t = e[yn] || null, typeof (t = t == null ? null : t[n]) == "function" && e.removeEventListener(o, t, i), typeof r == "function")) {
						typeof t != "function" && t !== null && (n in e ? e[n] = null : e.hasAttribute(n) && e.removeAttribute(n)), e.addEventListener(o, r, i);
						break e;
					}
					B = !0, n in e ? e[n] = r : !0 === r ? e.setAttribute(n, "") : vr(e, n, r);
				}
				return;
		}
		B = !0;
	}
	function C6(e, t, n) {
		switch (t) {
			case "div":
			case "span":
			case "svg":
			case "path":
			case "a":
			case "g":
			case "p":
			case "li": break;
			case "img":
				Q("error", e), Q("load", e);
				var r = !1, i = !1, o;
				for (o in n) if (n.hasOwnProperty(o)) {
					var s = n[o];
					if (s != null) switch (o) {
						case "src":
							r = !0;
							break;
						case "srcSet":
							i = !0;
							break;
						case "children":
						case "dangerouslySetInnerHTML": throw Error(a(137, t));
						default: $(e, t, o, s, n, null);
					}
				}
				i && $(e, t, "srcSet", n.srcSet, n, null), r && $(e, t, "src", n.src, n, null);
				return;
			case "input":
				Q("invalid", e);
				var c = o = s = i = null, l = null, u = null;
				for (r in n) if (n.hasOwnProperty(r)) {
					var d = n[r];
					if (d != null) switch (r) {
						case "name":
							i = d;
							break;
						case "type":
							s = d;
							break;
						case "checked":
							l = d;
							break;
						case "defaultChecked":
							u = d;
							break;
						case "value":
							o = d;
							break;
						case "defaultValue":
							c = d;
							break;
						case "children":
						case "dangerouslySetInnerHTML":
							if (d != null) throw Error(a(137, t));
							break;
						default: $(e, t, r, d, n, null);
					}
				}
				ni(e, o, c, l, u, s, i, !1);
				return;
			case "select":
				for (i in Q("invalid", e), r = s = o = null, n) if (n.hasOwnProperty(i) && (c = n[i]) != null) switch (i) {
					case "value":
						o = c;
						break;
					case "defaultValue":
						s = c;
						break;
					case "multiple": r = c;
					default: $(e, t, i, c, n, null);
				}
				t = o, n = s, e.multiple = !!r, t == null ? n != null && ii(e, !!r, n, !0) : ii(e, !!r, t, !1);
				return;
			case "textarea":
				for (s in Q("invalid", e), o = i = r = null, n) if (n.hasOwnProperty(s) && (c = n[s]) != null) switch (s) {
					case "value":
						r = c;
						break;
					case "defaultValue":
						i = c;
						break;
					case "children":
						o = c;
						break;
					case "dangerouslySetInnerHTML":
						if (c != null) throw Error(a(91));
						break;
					default: $(e, t, s, c, n, null);
				}
				oi(e, r, i, o);
				return;
			case "option":
				for (l in n) n.hasOwnProperty(l) && (r = n[l]) != null && (l === "selected" ? e.selected = r && typeof r != "function" && typeof r != "symbol" : $(e, t, l, r, n, null));
				return;
			case "dialog":
				Q("beforetoggle", e), Q("toggle", e), Q("cancel", e), Q("close", e);
				break;
			case "iframe":
			case "object":
				Q("load", e);
				break;
			case "video":
			case "audio":
				for (r = 0; r < o6.length; r++) Q(o6[r], e);
				break;
			case "image":
				Q("error", e), Q("load", e);
				break;
			case "details":
				Q("toggle", e);
				break;
			case "embed":
			case "source":
			case "link": Q("error", e), Q("load", e);
			case "area":
			case "base":
			case "br":
			case "col":
			case "hr":
			case "keygen":
			case "meta":
			case "param":
			case "track":
			case "wbr":
			case "menuitem":
				for (u in n) if (n.hasOwnProperty(u) && (r = n[u]) != null) switch (u) {
					case "children":
					case "dangerouslySetInnerHTML": throw Error(a(137, t));
					default: $(e, t, u, r, n, null);
				}
				return;
			default: if (di(t)) {
				for (d in n) n.hasOwnProperty(d) && (r = n[d]) !== void 0 && S6(e, t, d, r, n, void 0);
				return;
			}
		}
		for (c in n) n.hasOwnProperty(c) && (r = n[c]) != null && $(e, t, c, r, n, null);
	}
	var w6 = {};
	function T6(e, t, n, r) {
		switch (t) {
			case "div":
			case "span":
			case "svg":
			case "path":
			case "a":
			case "g":
			case "p":
			case "li": break;
			case "input":
				var i = null, o = null, s = null, c = null, l = null, u = null, d = null;
				for (m in n) {
					var f = n[m];
					if (n.hasOwnProperty(m) && f != null) switch (m) {
						case "checked":
						case "value": break;
						case "defaultValue": l = f;
						default: r.hasOwnProperty(m) || $(e, t, m, null, r, f);
					}
				}
				for (var p in r) {
					var m = r[p];
					if (f = n[p], r.hasOwnProperty(p) && (m != null || f != null)) switch (p) {
						case "type":
							m !== f && (B = !0), o = m;
							break;
						case "name":
							m !== f && (B = !0), i = m;
							break;
						case "checked":
							m !== f && (B = !0), u = m;
							break;
						case "defaultChecked":
							m !== f && (B = !0), d = m;
							break;
						case "value":
							m !== f && (B = !0), s = m;
							break;
						case "defaultValue":
							m !== f && (B = !0), c = m;
							break;
						case "children":
						case "dangerouslySetInnerHTML":
							if (m != null) throw Error(a(137, t));
							break;
						default: m !== f && $(e, t, p, m, r, f);
					}
				}
				ti(e, s, c, l, u, d, o, i);
				return;
			case "select":
				for (o in m = s = c = p = null, n) if (l = n[o], n.hasOwnProperty(o) && l != null) switch (o) {
					case "value": break;
					case "multiple": m = l;
					default: r.hasOwnProperty(o) || $(e, t, o, null, r, l);
				}
				for (i in r) if (o = r[i], l = n[i], r.hasOwnProperty(i) && (o != null || l != null)) switch (i) {
					case "value":
						o !== l && (B = !0), p = o;
						break;
					case "defaultValue":
						o !== l && (B = !0), c = o;
						break;
					case "multiple": o !== l && (B = !0), s = o;
					default: o !== l && $(e, t, i, o, r, l);
				}
				t = c, n = s, r = m, p == null ? !!r != !!n && (t == null ? ii(e, !!n, n ? [] : "", !1) : ii(e, !!n, t, !0)) : ii(e, !!n, p, !1);
				return;
			case "textarea":
				for (c in m = p = null, n) if (i = n[c], n.hasOwnProperty(c) && i != null && !r.hasOwnProperty(c)) switch (c) {
					case "value":
					case "children": break;
					default: $(e, t, c, null, r, i);
				}
				for (s in r) if (i = r[s], o = n[s], r.hasOwnProperty(s) && (i != null || o != null)) switch (s) {
					case "value":
						i !== o && (B = !0), p = i;
						break;
					case "defaultValue":
						i !== o && (B = !0), m = i;
						break;
					case "children": break;
					case "dangerouslySetInnerHTML":
						if (i != null) throw Error(a(91));
						break;
					default: i !== o && $(e, t, s, i, r, o);
				}
				ai(e, p, m);
				return;
			case "option":
				for (var h in n) p = n[h], n.hasOwnProperty(h) && p != null && !r.hasOwnProperty(h) && (h === "selected" ? e.selected = !1 : $(e, t, h, null, r, p));
				for (l in r) p = r[l], m = n[l], r.hasOwnProperty(l) && p !== m && (p != null || m != null) && (l === "selected" ? (p !== m && (B = !0), e.selected = p && typeof p != "function" && typeof p != "symbol") : $(e, t, l, p, r, m));
				return;
			case "img":
			case "link":
			case "area":
			case "base":
			case "br":
			case "col":
			case "embed":
			case "hr":
			case "keygen":
			case "meta":
			case "param":
			case "source":
			case "track":
			case "wbr":
			case "menuitem":
				for (var g in n) p = n[g], n.hasOwnProperty(g) && p != null && !r.hasOwnProperty(g) && $(e, t, g, null, r, p);
				for (u in r) if (p = r[u], m = n[u], r.hasOwnProperty(u) && p !== m && (p != null || m != null)) switch (u) {
					case "children":
					case "dangerouslySetInnerHTML":
						if (p != null) throw Error(a(137, t));
						break;
					default: $(e, t, u, p, r, m);
				}
				return;
			default: if (di(t)) {
				for (var _ in n) p = n[_], n.hasOwnProperty(_) && p !== void 0 && !r.hasOwnProperty(_) && S6(e, t, _, void 0, r, p);
				for (d in r) p = r[d], m = n[d], !r.hasOwnProperty(d) || p === m || p === void 0 && m === void 0 || S6(e, t, d, p, r, m);
				return;
			}
		}
		for (var v in n) p = n[v], n.hasOwnProperty(v) && p != null && !r.hasOwnProperty(v) && $(e, t, v, null, r, p);
		for (f in r) p = r[f], m = n[f], !r.hasOwnProperty(f) || p === m || p == null && m == null || $(e, t, f, p, r, m);
	}
	function E6(e) {
		switch (e) {
			case "css":
			case "script":
			case "font":
			case "img":
			case "image":
			case "input":
			case "link": return !0;
			default: return !1;
		}
	}
	function eb() {
		if (typeof performance.getEntriesByType == "function") {
			for (var e = 0, t = 0, n = performance.getEntriesByType("resource"), r = 0; r < n.length; r++) {
				var i = n[r], a = i.transferSize, o = i.initiatorType, s = i.duration;
				if (a && s && E6(o)) {
					for (o = 0, s = i.responseEnd, r += 1; r < n.length; r++) {
						var c = n[r], l = c.startTime;
						if (l > s) break;
						var u = c.transferSize, d = c.initiatorType;
						u && E6(d) && (c = c.responseEnd, o += u * (c < s ? 1 : (s - l) / (c - l)));
					}
					if (--r, t += 8 * (a + o) / (i.duration / 1e3), e++, 10 < e) break;
				}
			}
			if (0 < e) return t / e / 1e6;
		}
		return navigator.connection && typeof (e = navigator.connection.downlink) == "number" ? e : 5;
	}
	var tb = null, nb = null;
	function rb(e) {
		return e.nodeType === 9 ? e : e.ownerDocument;
	}
	function ib(e) {
		switch (e) {
			case "http://www.w3.org/2000/svg": return 1;
			case "http://www.w3.org/1998/Math/MathML": return 2;
			default: return 0;
		}
	}
	function ab(e, t) {
		if (e === 0) switch (t) {
			case "svg": return 1;
			case "math": return 2;
			default: return 0;
		}
		return e === 1 && t === "foreignObject" ? 0 : e;
	}
	function ob(e, t, n, r) {
		return n = rb(n).createElement(e), n[vn] = r, n[yn] = t, C6(n, e, t), ar(n), n;
	}
	function sb(e, t) {
		return e === "textarea" || e === "noscript" || typeof t.children == "string" || typeof t.children == "number" || typeof t.children == "bigint" || typeof t.dangerouslySetInnerHTML == "object" && t.dangerouslySetInnerHTML !== null && t.dangerouslySetInnerHTML.__html != null;
	}
	var cb = null, lb = typeof setTimeout == "function" ? setTimeout : void 0, ub = typeof clearTimeout == "function" ? clearTimeout : void 0, db = typeof Promise == "function" ? Promise : void 0, fb = typeof requestAnimationFrame == "function" ? requestAnimationFrame : lb, pb = typeof queueMicrotask == "function" ? queueMicrotask : db === void 0 ? lb : function(e) {
		return db.resolve(null).then(e).catch(mb);
	};
	function mb(e) {
		setTimeout(function() {
			throw e;
		});
	}
	function hb(e) {
		return e === "head";
	}
	function gb(e, t) {
		var n = t, r = 0;
		do {
			var i = n.nextSibling;
			if (e.removeChild(n), i && i.nodeType === 8) {
				if ((n = i.data) === "/$" || n === "/&") {
					if (r === 0) {
						e.removeChild(i), w7(t);
						return;
					}
					r--;
				} else if (n === "$" || n === "$?" || n === "$~" || n === "$!" || n === "&") r++;
				else if (n === "html") lx(e.ownerDocument.documentElement);
				else if (n === "head") {
					n = e.ownerDocument.head, lx(n);
					for (var a = n.firstChild; a;) {
						var o = a.nextSibling, s = a.nodeName;
						a[Tn] || s === "SCRIPT" || s === "STYLE" || s === "LINK" && a.rel.toLowerCase() === "stylesheet" || n.removeChild(a), a = o;
					}
				} else n === "body" && lx(e.ownerDocument.body);
			}
			n = i;
		} while (n);
		w7(t);
	}
	function _b(e, t) {
		var n = e;
		e = 0;
		do {
			var r = n.nextSibling;
			if (n.nodeType === 1 ? t ? (n._stashedDisplay = n.style.display, n.style.display = "none") : (n.style.display = n._stashedDisplay || "", n.getAttribute("style") === "" && n.removeAttribute("style")) : n.nodeType === 3 && (t ? (n._stashedText = n.nodeValue, n.nodeValue = "") : n.nodeValue = n._stashedText || ""), r && r.nodeType === 8) {
				if ((n = r.data) === "/$") {
					if (e === 0) break;
					e--;
				} else n !== "$" && n !== "$?" && n !== "$~" && n !== "$!" || e++;
			}
			n = r;
		} while (n);
	}
	function vb(e, t, n) {
		if (t = CSS.escape(t) === t ? t : "r-" + btoa(t).replace(/=/g, ""), e.style.viewTransitionName = t, n != null && (e.style.viewTransitionClass = n), (n = getComputedStyle(e)).display === "inline") {
			if ((t = e.getClientRects()).length === 1) var r = 1;
			else for (var i = r = 0; i < t.length; i++) {
				var a = t[i];
				0 < a.width && 0 < a.height && r++;
			}
			r === 1 && (e = e.style, e.display = t.length === 1 ? "inline-block" : "block", e.marginTop = "-" + n.paddingTop, e.marginBottom = "-" + n.paddingBottom);
		}
	}
	function yb(e, t) {
		e = e.style, t = t.style;
		var n = t == null ? null : t.hasOwnProperty("viewTransitionName") ? t.viewTransitionName : t.hasOwnProperty("view-transition-name") ? t["view-transition-name"] : null;
		e.viewTransitionName = n == null || typeof n == "boolean" ? "" : ("" + n).trim(), n = t == null ? null : t.hasOwnProperty("viewTransitionClass") ? t.viewTransitionClass : t.hasOwnProperty("view-transition-class") ? t["view-transition-class"] : null, e.viewTransitionClass = n == null || typeof n == "boolean" ? "" : ("" + n).trim(), e.display === "inline-block" && (t == null ? e.display = e.margin = "" : (n = t.display, e.display = n == null || typeof n == "boolean" ? "" : n, (n = t.margin) == null ? (n = t.hasOwnProperty("marginTop") ? t.marginTop : t["margin-top"], e.marginTop = n == null || typeof n == "boolean" ? "" : n, t = t.hasOwnProperty("marginBottom") ? t.marginBottom : t["margin-bottom"], e.marginBottom = t == null || typeof t == "boolean" ? "" : t) : e.margin = n));
	}
	function bb(e, t, n) {
		return n = n.ownerDocument.defaultView, {
			rect: e,
			abs: t.position === "absolute" || t.position === "fixed",
			clip: t.clipPath !== "none" || t.overflow !== "visible" || t.filter !== "none" || t.mask !== "none" || t.mask !== "none" || t.borderRadius !== "0px",
			view: 0 <= e.bottom && 0 <= e.right && e.top <= n.innerHeight && e.left <= n.innerWidth
		};
	}
	function xb(e) {
		return bb(e.getBoundingClientRect(), getComputedStyle(e), e);
	}
	function Sb(e) {
		var t = e.getBoundingClientRect();
		t = new DOMRect(t.x + 2e4, t.y + 2e4, t.width, t.height);
		var n = getComputedStyle(e);
		return bb(t, n, e);
	}
	function Cb(e) {
		return e.documentElement.clientHeight;
	}
	function wb(e) {
		this.addEventListener("load", e), this.addEventListener("error", e);
	}
	function Tb(e, t, n, r, i, a, o, s, c) {
		var l = t.nodeType === 9 ? t : t.ownerDocument;
		try {
			var u = l.startViewTransition({
				update: function() {
					var t = l.defaultView, n = t.navigation && t.navigation.transition, o = l.fonts.status;
					r();
					var s = [];
					if (o === "loaded" && (Cb(l), l.fonts.status === "loading" && s.push(l.fonts.ready)), o = s.length, e !== null) for (var c = e.suspenseyImages, u = 0, d = 0; d < c.length; d++) {
						var f = c[d];
						if (!f.complete) {
							var p = f.getBoundingClientRect();
							if (0 < p.bottom && 0 < p.right && p.top < t.innerHeight && p.left < t.innerWidth) {
								if ((u += o5(f)) > l5) {
									s.length = o;
									break;
								}
								f = new Promise(wb.bind(f)), s.push(f);
							}
						}
					}
					if (0 < s.length) return t = Promise.race([Promise.all(s), new Promise(function(e) {
						return setTimeout(e, 500);
					})]).then(i, i), (n ? Promise.allSettled([n.finished, t]) : t).then(a, a);
					if (i(), n) return n.finished.then(a, a);
					a();
				},
				types: n
			});
			l.__reactViewTransition = u;
			var d = [];
			return u.ready.then(function() {
				for (var e = l.documentElement.getAnimations({ subtree: !0 }), t = 0; t < e.length; t++) {
					var n = e[t], r = n.effect, i = r.pseudoElement;
					if (i != null && i.startsWith("::view-transition")) {
						d.push(n), n = r.getKeyframes();
						for (var a = i = void 0, s = !0, c = 0; c < n.length; c++) {
							var u = n[c], f = u.width;
							if (i === void 0) i = f;
							else if (i !== f) {
								s = !1;
								break;
							}
							if (f = u.height, a === void 0) a = f;
							else if (a !== f) {
								s = !1;
								break;
							}
							delete u.width, delete u.height, u.transform === "none" && delete u.transform;
						}
						s && i !== void 0 && a !== void 0 && (r.setKeyframes(n), (s = getComputedStyle(r.target, r.pseudoElement)).width !== i || s.height !== a) && (s = n[0], s.width = i, s.height = a, s = n[n.length - 1], s.width = i, s.height = a, r.setKeyframes(n));
					}
				}
				o();
			}, function(e) {
				l.__reactViewTransition === u && (l.__reactViewTransition = null);
				try {
					if (typeof e == "object" && e) switch (e.name) {
						case "InvalidStateError": (e.message === "View transition was skipped because document visibility state is hidden." || e.message === "Skipping view transition because document visibility state has become hidden." || e.message === "Skipping view transition because viewport size changed." || e.message === "Transition was aborted because of invalid state") && (e = null);
					}
					e !== null && c(e);
				} finally {
					r(), i(), o();
				}
			}), u.finished.finally(function() {
				for (var e = 0; e < d.length; e++) d[e].cancel();
				l.__reactViewTransition === u && (l.__reactViewTransition = null), s();
			}), u;
		} catch {
			return r(), i(), o(), null;
		}
	}
	function Eb(e, t) {
		this._scope = document.documentElement, this._selector = "::view-transition-" + e + "(" + t + ")";
	}
	Eb.prototype.animate = function(e, t) {
		return t = typeof t == "number" ? { duration: t } : w({}, t), t.pseudoElement = this._selector, this._scope.animate(e, t);
	}, Eb.prototype.getAnimations = function() {
		for (var e = this._scope, t = this._selector, n = e.getAnimations({ subtree: !0 }), r = [], i = 0; i < n.length; i++) {
			var a = n[i].effect;
			a !== null && a.target === e && a.pseudoElement === t && r.push(n[i]);
		}
		return r;
	}, Eb.prototype.getComputedStyle = function() {
		return getComputedStyle(this._scope, this._selector);
	};
	function e8(e) {
		return {
			name: e,
			group: new Eb("group", e),
			imagePair: new Eb("image-pair", e),
			old: new Eb("old", e),
			new: new Eb("new", e)
		};
	}
	function t8(e) {
		this._fragmentFiber = e, this._observers = this._eventListeners = null;
	}
	t8.prototype.addEventListener = function(e, t, n) {
		var r = null, i = null;
		if (!(n != null && typeof n != "boolean" && (r = n.signal || null) !== null && r.aborted)) {
			this._eventListeners === null && (this._eventListeners = []);
			var a = this._eventListeners;
			if (o8(a, e, t, n) === -1) {
				var o = this, s = t;
				n != null && typeof n != "boolean" && !0 === n.once && (s = function(r) {
					o.removeEventListener(e, t, n), typeof t == "function" ? t.call(this, r) : t.handleEvent(r);
				}), r !== null && (i = o.removeEventListener.bind(o, e, t, n), r.addEventListener("abort", i, { once: !0 }), i = r.removeEventListener.bind(r, "abort", i)), r = i8(n), a.push({
					type: e,
					listener: t,
					optionsOrUseCapture: n,
					attachedListener: s,
					cleanup: i
				}), f(this._fragmentFiber.child, !1, n8, e, s, r);
			}
			this._eventListeners = a;
		}
	};
	function n8(e, t, n, r) {
		return _(e).addEventListener(t, n, r), !1;
	}
	t8.prototype.removeEventListener = function(e, t, n) {
		var r = this._eventListeners;
		if (r !== null && (t = o8(r, e, t, n)) !== -1) {
			var i = r[t];
			n = i.attachedListener;
			var a = i.cleanup;
			i = i8(i.optionsOrUseCapture), f(this._fragmentFiber.child, !1, r8, e, n, i), r.splice(t, 1), a !== null && a();
		}
	};
	function r8(e, t, n, r) {
		return _(e).removeEventListener(t, n, r), !1;
	}
	function i8(e) {
		return e != null && typeof e != "boolean" && (!0 === e.once || e.signal instanceof AbortSignal) ? {
			capture: e.capture,
			passive: e.passive
		} : e;
	}
	function a8(e) {
		return e == null ? "c=0" : typeof e == "boolean" ? "c=" + (e ? "1" : "0") : "c=" + (e.capture ? "1" : "0");
	}
	function o8(e, t, n, r) {
		if (e.length === 0) return -1;
		r = a8(r);
		for (var i = 0; i < e.length; i++) {
			var a = e[i];
			if (a.type === t && a.listener === n && a8(a.optionsOrUseCapture) === r) return i;
		}
		return -1;
	}
	t8.prototype.dispatchEvent = function(e) {
		var t = p(this._fragmentFiber);
		if (t === null) return !0;
		t = _(t);
		var n = this._eventListeners;
		if (n !== null && 0 < n.length || !e.bubbles) {
			var r = t.nodeType === 9 ? t.createComment("") : document.createTextNode("");
			if (n) for (var i = 0; i < n.length; i++) {
				var a = n[i];
				r.addEventListener(a.type, a.attachedListener, i8(a.optionsOrUseCapture));
			}
			if (t.appendChild(r), e = r.dispatchEvent(e), n) for (i = 0; i < n.length; i++) a = n[i], r.removeEventListener(a.type, a.attachedListener, i8(a.optionsOrUseCapture));
			return t.removeChild(r), e;
		}
		return t.dispatchEvent(e);
	}, t8.prototype.focus = function(e) {
		f(this._fragmentFiber.child, !0, s8, e, void 0, void 0);
	};
	function s8(e, t) {
		return e.tag !== 6 && (e = _(e), ox(e, t));
	}
	t8.prototype.focusLast = function(e) {
		var t = [];
		f(this._fragmentFiber.child, !0, c8, t, void 0, void 0);
		for (var n = t.length - 1; 0 <= n && !s8(t[n], e); n--);
	};
	function c8(e, t) {
		return t.push(e), !1;
	}
	t8.prototype.blur = function() {
		var e = p(this._fragmentFiber);
		e !== null && (e = _(e), (e = rb(e).activeElement) !== null && f(this._fragmentFiber.child, !1, l8, e, void 0, void 0));
	};
	function l8(e, t) {
		return e.tag === 6 ? !1 : (e = _(e)) === t || e.contains(t) ? (t.blur(), !0) : !1;
	}
	t8.prototype.observeUsing = function(e) {
		this._observers === null && (this._observers = /* @__PURE__ */ new Set()), this._observers.add(e), f(this._fragmentFiber.child, !1, u8, e, void 0, void 0);
	};
	function u8(e, t) {
		return e.tag === 6 || (e = _(e), t.observe(e)), !1;
	}
	t8.prototype.unobserveUsing = function(e) {
		var t = this._observers;
		if (t !== null && t.has(e)) {
			t.delete(e), f(this._fragmentFiber.child, !1, d8, e, void 0, void 0);
			for (var n = t = 0; n < f8.length; n++) {
				var r = f8[n];
				r.fragmentInstance === this && r.observer === e ? e.unobserve(r.instance) : f8[t++] = r;
			}
			f8.length = t;
		}
	};
	function d8(e, t) {
		return e.tag === 6 || (e = _(e), t.unobserve(e)), !1;
	}
	var f8 = [], p8 = !1;
	function m8(e, t, n) {
		f8.push({
			fragmentInstance: e,
			observer: t,
			instance: n
		}), p8 || (p8 = !0, function(e) {
			fb(function() {
				fb(function(t) {
					return e(t);
				});
			});
		}(function() {
			p8 = !1;
			var e = f8;
			f8 = [];
			for (var t = 0; t < e.length; t++) {
				var n = e[t];
				n.observer.unobserve(n.instance);
			}
		}));
	}
	t8.prototype.getClientRects = function() {
		var e = [];
		return f(this._fragmentFiber.child, !1, h8, e, void 0, void 0), e;
	};
	function h8(e, t) {
		if (e.tag === 6) {
			e = e.stateNode;
			var n = e.ownerDocument.createRange();
			n.selectNodeContents(e), t.push.apply(t, n.getClientRects());
		} else e = _(e), t.push.apply(t, e.getClientRects());
		return !1;
	}
	t8.prototype.getRootNode = function(e) {
		var t = p(this._fragmentFiber);
		return t === null ? this : _(t).getRootNode(e);
	}, t8.prototype.compareDocumentPosition = function(e) {
		var t = p(this._fragmentFiber);
		if (t === null) return Node.DOCUMENT_POSITION_DISCONNECTED;
		var n = [];
		f(this._fragmentFiber.child, !1, c8, n, void 0, void 0);
		var r = _(t);
		if (n.length === 0) {
			if (n = r, m(this._fragmentFiber)) {
				e: {
					for (t = this._fragmentFiber.return; t !== null;) {
						if (t.tag === 4) {
							t = t.stateNode.containerInfo;
							break e;
						}
						if (t.tag === 3 || t.tag === 5 || t.tag === 27) break;
						t = t.return;
					}
					t = null;
				}
				t != null && (n = t);
			}
			t = this._fragmentFiber;
			var i = r = n.compareDocumentPosition(e);
			return n === e ? i = Node.DOCUMENT_POSITION_CONTAINS : r & Node.DOCUMENT_POSITION_CONTAINED_BY && ((n = h(t)[1]) === null ? i = Node.DOCUMENT_POSITION_PRECEDING : (e = _(n).compareDocumentPosition(e), i = e === 0 || e & Node.DOCUMENT_POSITION_FOLLOWING ? Node.DOCUMENT_POSITION_FOLLOWING : Node.DOCUMENT_POSITION_PRECEDING)), i |= Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC;
		}
		t = _(n[0]), i = _(n[n.length - 1]);
		var a = m(this._fragmentFiber) ? t.parentElement : r;
		if (a == null) return Node.DOCUMENT_POSITION_DISCONNECTED;
		r = a.compareDocumentPosition(t) & Node.DOCUMENT_POSITION_CONTAINED_BY, a = a.compareDocumentPosition(i) & Node.DOCUMENT_POSITION_CONTAINED_BY;
		var o = t.compareDocumentPosition(e), s = i.compareDocumentPosition(e), c = o & Node.DOCUMENT_POSITION_CONTAINED_BY || s & Node.DOCUMENT_POSITION_CONTAINED_BY;
		return s = r && a && o & Node.DOCUMENT_POSITION_FOLLOWING && s & Node.DOCUMENT_POSITION_PRECEDING, (t = r && t === e || a && i === e || c || s ? Node.DOCUMENT_POSITION_CONTAINED_BY : !r && t === e || !a && i === e ? Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC : o) & Node.DOCUMENT_POSITION_DISCONNECTED || t & Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC || g8(t, this._fragmentFiber, n[0], n[n.length - 1], e) ? t : Node.DOCUMENT_POSITION_IMPLEMENTATION_SPECIFIC;
	};
	function g8(e, t, n, r, i) {
		var a = tr(i);
		if (e & Node.DOCUMENT_POSITION_CONTAINED_BY) {
			if (n = !!a) e: {
				for (; a !== null;) {
					if (a.tag === 7 && (a === t || a.alternate === t)) {
						n = !0;
						break e;
					}
					a = a.return;
				}
				n = !1;
			}
			return n;
		}
		if (e & Node.DOCUMENT_POSITION_CONTAINS) {
			if (a === null) return a = i.ownerDocument, i === a || i === a.documentElement || i === a.body;
			e: {
				for (a = t, t = p(t); a !== null;) {
					if (!(a.tag !== 5 && a.tag !== 3 && a.tag !== 27 || a !== t && a.alternate !== t)) {
						a = !0;
						break e;
					}
					a = a.return;
				}
				a = !1;
			}
			return a;
		}
		return e & Node.DOCUMENT_POSITION_PRECEDING ? ((t = !!a) && !(t = a === n) && ((t = C(n, a, S)) === null ? t = !1 : (f(t, !0, b, a, n), a = v, v = null, t = a !== null)), t) : e & Node.DOCUMENT_POSITION_FOLLOWING ? ((t = !!a) && !(t = a === r) && ((t = C(r, a, S)) === null ? t = !1 : (f(t, !0, x, a, r), a = v, y = v = null, t = a !== null)), t) : !1;
	}
	function _8(e, t) {
		var n = e.ownerDocument.createRange();
		n.selectNodeContents(e), e = n.getBoundingClientRect(), window.scrollTo(window.scrollX + e.left, t ? window.scrollY + e.top : window.scrollY + e.bottom - window.innerHeight);
	}
	t8.prototype.scrollIntoView = function(e) {
		if (typeof e == "object") throw Error(a(566));
		var t = [];
		f(this._fragmentFiber.child, !1, c8, t, void 0, void 0);
		var n = !1 !== e;
		if (t.length === 0) {
			var r = h(this._fragmentFiber);
			if ((r = n ? r[1] || r[0] || p(this._fragmentFiber) : r[0] || r[1]) === null) return;
			if (r.tag === 6) {
				e = _(r), _8(e, n);
				return;
			}
			if ((r = _(r)).nodeType !== 9) {
				if (r.nodeType === 11) {
					(n = "host" in r ? r.host : null) !== null && n.scrollIntoView(e);
					return;
				}
				r.scrollIntoView(e);
			}
		}
		for (r = n ? t.length - 1 : 0; r !== (n ? -1 : t.length);) {
			var i = t[r];
			i.tag === 6 ? (i = _(i), _8(i, n)) : _(i).scrollIntoView(e), r += n ? -1 : 1;
		}
	};
	function v8(e, t) {
		return e = _(e), y8(e, t), !1;
	}
	function y8(e, t) {
		e.reactFragments ??= /* @__PURE__ */ new Set(), e.reactFragments.add(t);
	}
	function b8(e, t) {
		var n = t._eventListeners;
		if (n !== null) for (var r = 0; r < n.length; r++) {
			var i = n[r];
			e.addEventListener(i.type, i.attachedListener, i8(i.optionsOrUseCapture));
		}
		e.nodeType !== 3 && ((n = t._observers) !== null && n.forEach(function(n) {
			for (var r = 0, i = 0; i < f8.length; i++) {
				var a = f8[i];
				(a.fragmentInstance !== t || a.observer !== n || a.instance !== e) && (f8[r++] = a);
			}
			f8.length = r, n.observe(e);
		}), y8(e, t));
	}
	function x8(e, t) {
		var n = t._eventListeners;
		if (n !== null) for (var r = 0; r < n.length; r++) {
			var i = n[r];
			e.removeEventListener(i.type, i.attachedListener, i8(i.optionsOrUseCapture));
		}
		e.nodeType !== 3 && ((n = t._observers) !== null && n.forEach(function(n) {
			typeof n.rootMargin == "string" ? m8(t, n, e) : n.unobserve(e);
		}), e.reactFragments != null && e.reactFragments.delete(t));
	}
	function S8(e) {
		var t = e.firstChild;
		for (t && t.nodeType === 10 && (t = t.nextSibling); t;) {
			var n = t;
			switch (t = t.nextSibling, n.nodeName) {
				case "HTML":
				case "HEAD":
				case "BODY":
					S8(n), er(n);
					continue;
				case "SCRIPT":
				case "STYLE": continue;
				case "LINK": if (n.rel.toLowerCase() === "stylesheet") continue;
			}
			e.removeChild(n);
		}
	}
	function C8(e, t, n, r) {
		for (; e.nodeType === 1;) {
			var i = n;
			if (e.nodeName.toLowerCase() !== t.toLowerCase()) {
				if (!r && (e.nodeName !== "INPUT" || e.type !== "hidden")) break;
			} else if (!r) {
				if (t === "input" && e.type === "hidden") {
					var a = i.name == null ? null : "" + i.name;
					if (i.type === "hidden" && e.getAttribute("name") === a) return e;
				} else return e;
			} else if (!e[Tn]) switch (t) {
				case "meta":
					if (!e.hasAttribute("itemprop")) break;
					return e;
				case "link":
					if ((a = e.getAttribute("rel")) === "stylesheet" && e.hasAttribute("data-precedence") || a !== i.rel || e.getAttribute("href") !== (i.href == null || i.href === "" ? null : i.href) || e.getAttribute("crossorigin") !== (i.crossOrigin == null ? null : i.crossOrigin) || e.getAttribute("title") !== (i.title == null ? null : i.title)) break;
					return e;
				case "style":
					if (e.hasAttribute("data-precedence")) break;
					return e;
				case "script":
					if (((a = e.getAttribute("src")) !== (i.src == null ? null : i.src) || e.getAttribute("type") !== (i.type == null ? null : i.type) || e.getAttribute("crossorigin") !== (i.crossOrigin == null ? null : i.crossOrigin)) && a && e.hasAttribute("async") && !e.hasAttribute("itemprop")) break;
					return e;
				default: return e;
			}
			if ((e = nx(e.nextSibling)) === null) break;
		}
		return null;
	}
	function w8(e, t, n) {
		if (t === "") return null;
		for (; e.nodeType !== 3;) if ((e.nodeType !== 1 || e.nodeName !== "INPUT" || e.type !== "hidden") && !n || (e = nx(e.nextSibling)) === null) return null;
		return e;
	}
	function T8(e, t) {
		for (; e.nodeType !== 8;) if ((e.nodeType !== 1 || e.nodeName !== "INPUT" || e.type !== "hidden") && !t || (e = nx(e.nextSibling)) === null) return null;
		return e;
	}
	function E8(e) {
		return e.data === "$?" || e.data === "$~";
	}
	function ex(e) {
		return e.data === "$!" || e.data === "$?" && e.ownerDocument.readyState !== "loading";
	}
	function tx(e, t) {
		var n = e.ownerDocument;
		if (e.data === "$~") e._reactRetry = t;
		else if (e.data !== "$?" || n.readyState !== "loading") t();
		else {
			var r = function() {
				t(), n.removeEventListener("DOMContentLoaded", r);
			};
			n.addEventListener("DOMContentLoaded", r), e._reactRetry = r;
		}
	}
	function nx(e) {
		for (; e != null; e = e.nextSibling) {
			var t = e.nodeType;
			if (t === 1 || t === 3) break;
			if (t === 8) {
				if ((t = e.data) === "$" || t === "$!" || t === "$?" || t === "$~" || t === "&" || t === "F!" || t === "F") break;
				if (t === "/$" || t === "/&") return null;
			}
		}
		return e;
	}
	var rx = null;
	function ix(e) {
		e = e.nextSibling;
		for (var t = 0; e;) {
			if (e.nodeType === 8) {
				var n = e.data;
				if (n === "/$" || n === "/&") {
					if (t === 0) return nx(e.nextSibling);
					t--;
				} else n !== "$" && n !== "$!" && n !== "$?" && n !== "$~" && n !== "&" || t++;
			}
			e = e.nextSibling;
		}
		return null;
	}
	function ax(e) {
		e = e.previousSibling;
		for (var t = 0; e;) {
			if (e.nodeType === 8) {
				var n = e.data;
				if (n === "$" || n === "$!" || n === "$?" || n === "$~" || n === "&") {
					if (t === 0) return e;
					t--;
				} else n !== "/$" && n !== "/&" || t++;
			}
			e = e.previousSibling;
		}
		return null;
	}
	function ox(e, t) {
		function n() {
			r = !0;
		}
		if (e.ownerDocument.activeElement === e) return !0;
		var r = !1;
		try {
			e.ownerDocument.addEventListener("focus", n, !0), (e.focus || HTMLElement.prototype.focus).call(e, t);
		} finally {
			e.ownerDocument.removeEventListener("focus", n, !0);
		}
		return r;
	}
	function sx(e, t, n) {
		switch (t = rb(n), e) {
			case "html":
				if (!(e = t.documentElement)) throw Error(a(452));
				return e;
			case "head":
				if (!(e = t.head)) throw Error(a(453));
				return e;
			case "body":
				if (!(e = t.body)) throw Error(a(454));
				return e;
			default: throw Error(a(451));
		}
	}
	function cx(e, t, n) {
		for (var r in n) {
			var i = n[r];
			n.hasOwnProperty(r) && i != null && $(e, t, r, null, w6, i);
		}
		n.dangerouslySetInnerHTML != null && (e.textContent = ""), e.onclick === hi && (e.onclick = null), er(e);
	}
	function lx(e) {
		for (var t = e.attributes; t.length;) e.removeAttributeNode(t[0]);
		er(e);
	}
	var ux = /* @__PURE__ */ new Map(), dx = /* @__PURE__ */ new Set();
	function fx(e) {
		if (typeof e.getRootNode == "function") {
			var t = e.getRootNode();
			if (t.nodeType === 9 || t.nodeType === 11) return t;
		}
		return e.nodeType === 9 ? e : e.ownerDocument;
	}
	var px = I.d;
	I.d = {
		f: function() {
			var e = px.f(), t = l4();
			return e || t;
		},
		r: function(e) {
			var t = nr(e);
			t !== null && t.tag === 5 && t.type === "form" ? Th(t) : px.r(e);
		},
		D: function(e) {
			px.D(e), hx("dns-prefetch", e, null);
		},
		C: function(e, t) {
			px.C(e, t), hx("preconnect", e, t);
		},
		L: function(e, t, n) {
			px.L(e, t, n);
			var r = mx;
			if (r && e && t) {
				var i = "link[rel=\"preload\"][as=\"" + ei(t) + "\"]";
				t === "image" && n && n.imageSrcSet ? (i += "[imagesrcset=\"" + ei(n.imageSrcSet) + "\"]", typeof n.imageSizes == "string" && (i += "[imagesizes=\"" + ei(n.imageSizes) + "\"]")) : i += "[href=\"" + ei(e) + "\"]";
				var a = i;
				switch (t) {
					case "style":
						a = _x(e);
						break;
					case "script": a = xx(e);
				}
				if (!(ux.has(a) || (e = w({
					rel: "preload",
					href: t === "image" && n && n.imageSrcSet ? void 0 : e,
					as: t
				}, n), ux.set(a, e), r.querySelector(i) !== null || t === "style" && r.querySelector(vx(a)) || t === "script" && r.querySelector(Sx(a))))) {
					var o = r.createElement("link");
					C6(o, "link", e), t === "style" && (o[En] = !0, o.onload = o.onerror = function() {
						or(o);
					}), ar(o), r.head.appendChild(o);
				}
			}
		},
		m: function(e, t) {
			px.m(e, t);
			var n = mx;
			if (n && e) {
				var r = t && typeof t.as == "string" ? t.as : "script", i = "link[rel=\"modulepreload\"][as=\"" + ei(r) + "\"][href=\"" + ei(e) + "\"]", a = i;
				switch (r) {
					case "audioworklet":
					case "paintworklet":
					case "serviceworker":
					case "sharedworker":
					case "worker":
					case "script": a = xx(e);
				}
				if (!ux.has(a) && (e = w({
					rel: "modulepreload",
					href: e
				}, t), ux.set(a, e), n.querySelector(i) === null)) {
					switch (r) {
						case "audioworklet":
						case "paintworklet":
						case "serviceworker":
						case "sharedworker":
						case "worker":
						case "script": if (n.querySelector(Sx(a))) return;
					}
					r = n.createElement("link"), C6(r, "link", e), ar(r), n.head.appendChild(r);
				}
			}
		},
		X: function(e, t) {
			px.X(e, t);
			var n = mx;
			if (n && e) {
				var r = ir(n).hoistableScripts, i = xx(e), a = r.get(i);
				a || ((a = n.querySelector(Sx(i))) || (e = w({
					src: e,
					async: !0
				}, t), (t = ux.get(i)) && Ex(e, t), a = n.createElement("script"), ar(a), C6(a, "link", e), n.head.appendChild(a)), a = {
					type: "script",
					instance: a,
					count: 1,
					state: null
				}, r.set(i, a));
			}
		},
		S: function(e, t, n) {
			px.S(e, t, n);
			var r = mx;
			if (r && e) {
				var i = ir(r).hoistableStyles, a = _x(e);
				t ||= "default";
				var o = i.get(a);
				if (!o) {
					var s = {
						loading: 0,
						preload: null
					};
					if (o = r.querySelector(vx(a))) s.loading = 5;
					else {
						e = w({
							rel: "stylesheet",
							href: e,
							"data-precedence": t
						}, n), (n = ux.get(a)) && Tx(e, n);
						var c = o = r.createElement("link");
						ar(c), C6(c, "link", e), c._p = new Promise(function(e, t) {
							c.onload = e, c.onerror = t;
						}), c.addEventListener("load", function() {
							s.loading |= 1;
						}), c.addEventListener("error", function() {
							s.loading |= 2;
						}), s.loading |= 4, wx(o, t, r);
					}
					o = {
						type: "stylesheet",
						instance: o,
						count: 1,
						state: s
					}, i.set(a, o);
				}
			}
		},
		M: function(e, t) {
			px.M(e, t);
			var n = mx;
			if (n && e) {
				var r = ir(n).hoistableScripts, i = xx(e), a = r.get(i);
				a || ((a = n.querySelector(Sx(i))) || (e = w({
					src: e,
					async: !0,
					type: "module"
				}, t), (t = ux.get(i)) && Ex(e, t), a = n.createElement("script"), ar(a), C6(a, "link", e), n.head.appendChild(a)), a = {
					type: "script",
					instance: a,
					count: 1,
					state: null
				}, r.set(i, a));
			}
		}
	};
	var mx = typeof document > "u" ? null : document;
	function hx(e, t, n) {
		var r = mx;
		if (r && typeof t == "string" && t) {
			var i = ei(t);
			i = "link[rel=\"" + e + "\"][href=\"" + i + "\"]", typeof n == "string" && (i += "[crossorigin=\"" + n + "\"]"), dx.has(i) || (dx.add(i), e = {
				rel: e,
				crossOrigin: n,
				href: t
			}, r.querySelector(i) === null && (t = r.createElement("link"), C6(t, "link", e), ar(t), r.head.appendChild(t)));
		}
	}
	function gx(e, t, n, r) {
		var i = (i = be.current) ? fx(i) : null;
		if (!i) throw Error(a(446));
		switch (e) {
			case "meta":
			case "title": return null;
			case "style": return typeof n.precedence == "string" && typeof n.href == "string" ? (n = _x(n.href), t = ir(i).hoistableStyles, (r = t.get(n)) || (r = {
				type: "style",
				instance: null,
				count: 0,
				state: null
			}, t.set(n, r)), r) : {
				type: "void",
				instance: null,
				count: 0,
				state: null
			};
			case "link":
				if (n.rel === "stylesheet" && typeof n.href == "string" && typeof n.precedence == "string") {
					e = _x(n.href);
					var o = ir(i).hoistableStyles, s = o.get(e);
					if (s || (i = i.ownerDocument || i, s = {
						type: "stylesheet",
						instance: null,
						count: 0,
						state: {
							loading: 0,
							preload: null
						}
					}, o.set(e, s), (o = i.querySelector(vx(e))) ? o._p || (s.instance = o, s.state.loading = 5) : ((o = ux.get(e)) || (o = {
						rel: "preload",
						as: "style",
						href: n.href,
						crossOrigin: n.crossOrigin,
						integrity: n.integrity,
						media: n.media,
						hrefLang: n.hrefLang,
						referrerPolicy: n.referrerPolicy
					}, ux.set(e, o)), bx(i, e, o, s.state))), t && r === null) throw Error(a(528, ""));
					return s;
				}
				if (t && r !== null) throw Error(a(529, ""));
				return null;
			case "script": return t = n.async, typeof (n = n.src) == "string" && t && typeof t != "function" && typeof t != "symbol" ? (n = xx(n), t = ir(i).hoistableScripts, (r = t.get(n)) || (r = {
				type: "script",
				instance: null,
				count: 0,
				state: null
			}, t.set(n, r)), r) : {
				type: "void",
				instance: null,
				count: 0,
				state: null
			};
			default: throw Error(a(444, e));
		}
	}
	function _x(e) {
		return "href=\"" + ei(e) + "\"";
	}
	function vx(e) {
		return "link[rel=\"stylesheet\"][" + e + "]";
	}
	function yx(e) {
		return w({}, e, {
			"data-precedence": e.precedence,
			precedence: null
		});
	}
	function bx(e, t, n, r) {
		if (t = e.querySelector("link[rel=\"preload\"][as=\"style\"][" + t + "]")) {
			if (!0 !== t[En]) {
				r.loading = 1;
				return;
			}
		} else t = e.createElement("link"), t[En] = !0, t.onload = t.onerror = or.bind(null, t), C6(t, "link", n), ar(t), e.head.appendChild(t);
		r.preload = t, t.addEventListener("load", function() {
			return r.loading |= 1;
		}), t.addEventListener("error", function() {
			return r.loading |= 2;
		});
	}
	function xx(e) {
		return "[src=\"" + ei(e) + "\"]";
	}
	function Sx(e) {
		return "script[async]" + e;
	}
	function Cx(e, t, n) {
		if (t.count++, t.instance === null) switch (t.type) {
			case "style":
				var r = e.querySelector("style[data-href~=\"" + ei(n.href) + "\"]");
				if (r) return t.instance = r, ar(r), r;
				var i = w({}, n, {
					"data-href": n.href,
					"data-precedence": n.precedence,
					href: null,
					precedence: null
				});
				return r = (e.ownerDocument || e).createElement("style"), ar(r), C6(r, "style", i), wx(r, n.precedence, e), t.instance = r;
			case "stylesheet":
				i = _x(n.href);
				var o = e.querySelector(vx(i));
				if (o) return t.state.loading |= 4, t.instance = o, ar(o), o;
				r = yx(n), (i = ux.get(i)) && Tx(r, i), o = (e.ownerDocument || e).createElement("link"), ar(o);
				var s = o;
				return s._p = new Promise(function(e, t) {
					s.onload = e, s.onerror = t;
				}), C6(o, "link", r), t.state.loading |= 4, wx(o, n.precedence, e), t.instance = o;
			case "script": return o = xx(n.src), (i = e.querySelector(Sx(o))) ? (t.instance = i, ar(i), i) : (r = n, (i = ux.get(o)) && (r = w({}, n), Ex(r, i)), e = e.ownerDocument || e, i = e.createElement("script"), ar(i), C6(i, "link", r), e.head.appendChild(i), t.instance = i);
			case "void": return null;
			default: throw Error(a(443, t.type));
		}
		else t.type === "stylesheet" && !(t.state.loading & 4) && (r = t.instance, t.state.loading |= 4, wx(r, n.precedence, e));
		return t.instance;
	}
	function wx(e, t, n) {
		for (var r = n.querySelectorAll("link[rel=\"stylesheet\"][data-precedence],style[data-precedence]"), i = r.length ? r[r.length - 1] : null, a = i, o = 0; o < r.length; o++) {
			var s = r[o];
			if (s.dataset.precedence === t) a = s;
			else if (a !== i) break;
		}
		a ? a.parentNode.insertBefore(e, a.nextSibling) : (t = n.nodeType === 9 ? n.head : n).insertBefore(e, t.firstChild);
	}
	function Tx(e, t) {
		e.crossOrigin ??= t.crossOrigin, e.referrerPolicy ??= t.referrerPolicy, e.title ??= t.title;
	}
	function Ex(e, t) {
		e.crossOrigin ??= t.crossOrigin, e.referrerPolicy ??= t.referrerPolicy, e.integrity ??= t.integrity;
	}
	var e5 = null;
	function t5(e, t, n) {
		if (e5 === null) {
			var r = /* @__PURE__ */ new Map(), i = e5 = /* @__PURE__ */ new Map();
			i.set(n, r);
		} else i = e5, (r = i.get(n)) || (r = /* @__PURE__ */ new Map(), i.set(n, r));
		if (r.has(e)) return r;
		for (r.set(e, null), n = n.getElementsByTagName(e), i = 0; i < n.length; i++) {
			var a = n[i];
			if (!(a[Tn] || a[vn] || e === "link" && a.getAttribute("rel") === "stylesheet") && a.namespaceURI !== "http://www.w3.org/2000/svg") {
				var o = a.getAttribute(t) || "";
				o = e + o;
				var s = r.get(o);
				s ? s.push(a) : r.set(o, [a]);
			}
		}
		return r;
	}
	function n5(e, t, n) {
		(e = e.ownerDocument || e).head.insertBefore(n, t === "title" ? e.querySelector("head > title") : null);
	}
	function r5(e, t, n) {
		if (n === 1 || t.itemProp != null) return !1;
		switch (e) {
			case "meta":
			case "title": return !0;
			case "style":
				if (typeof t.precedence != "string" || typeof t.href != "string" || t.href === "") break;
				return !0;
			case "link":
				if (typeof t.rel != "string" || typeof t.href != "string" || t.href === "" || t.onLoad || t.onError) break;
				return t.rel !== "stylesheet" || (e = t.disabled, typeof t.precedence == "string" && e == null);
			case "script": if (t.async && typeof t.async != "function" && typeof t.async != "symbol" && !t.onLoad && !t.onError && t.src && typeof t.src == "string") return !0;
		}
		return !1;
	}
	function i5(e, t) {
		return e === "img" && t.src != null && t.src !== "" && t.onLoad == null && t.loading !== "lazy";
	}
	function a5(e) {
		return !(e.type === "stylesheet" && !(e.state.loading & 3));
	}
	function o5(e) {
		return (e.width || 100) * (e.height || 100) * (typeof devicePixelRatio == "number" ? devicePixelRatio : 1) * .25;
	}
	function s5(e, t) {
		typeof t.decode == "function" && (e.imgCount++, t.complete || (e.imgBytes += o5(t), e.suspenseyImages.push(t)), e = p5.bind(e), t.decode().then(e, e));
	}
	function c5(e, t, n, r) {
		if (n.type === "stylesheet" && (typeof r.media != "string" || !1 !== matchMedia(r.media).matches) && !(n.state.loading & 4)) {
			if (n.instance === null) {
				var i = _x(r.href), a = t.querySelector(vx(i));
				if (a) {
					typeof (t = a._p) == "object" && t && typeof t.then == "function" && (e.count++, e = f5.bind(e), t.then(e, e)), n.state.loading |= 4, n.instance = a, ar(a);
					return;
				}
				a = t.ownerDocument || t, r = yx(r), (i = ux.get(i)) && Tx(r, i), a = a.createElement("link"), ar(a);
				var o = a;
				o._p = new Promise(function(e, t) {
					o.onload = e, o.onerror = t;
				}), C6(a, "link", r), n.instance = a;
			}
			e.stylesheets === null && (e.stylesheets = /* @__PURE__ */ new Map()), e.stylesheets.set(n, t), (t = n.state.preload) && !(n.state.loading & 3) && (e.count++, n = f5.bind(e), t.addEventListener("load", n), t.addEventListener("error", n));
		}
	}
	var l5 = 0;
	function u5(e, t) {
		return e.stylesheets && e.count === 0 && h5(e, e.stylesheets), 0 < e.count || 0 < e.imgCount ? function(n) {
			var r = setTimeout(function() {
				if (e.stylesheets && h5(e, e.stylesheets), e.unsuspend) {
					var t = e.unsuspend;
					e.unsuspend = null, t();
				}
			}, 6e4 + t);
			0 < e.imgBytes && l5 === 0 && (l5 = 62500 * eb());
			var i = setTimeout(function() {
				if (e.waitingForImages = !1, e.count === 0 && (e.stylesheets && h5(e, e.stylesheets), e.unsuspend)) {
					var t = e.unsuspend;
					e.unsuspend = null, t();
				}
			}, (e.imgBytes > l5 ? 50 : 800) + t);
			return e.unsuspend = n, function() {
				e.unsuspend = null, clearTimeout(r), clearTimeout(i);
			};
		} : null;
	}
	function d5(e) {
		if (e.count === 0 && (e.imgCount === 0 || !e.waitingForImages)) {
			if (e.stylesheets) h5(e, e.stylesheets);
			else if (e.unsuspend) {
				var t = e.unsuspend;
				e.unsuspend = null, t();
			}
		}
	}
	function f5() {
		this.count--, d5(this);
	}
	function p5() {
		this.imgCount--, d5(this);
	}
	var m5 = null;
	function h5(e, t) {
		e.stylesheets = null, e.unsuspend !== null && (e.count++, m5 = /* @__PURE__ */ new Map(), t.forEach(g5, e), m5 = null, f5.call(e));
	}
	function g5(e, t) {
		if (!(t.state.loading & 4)) {
			var n = m5.get(e);
			if (n) var r = n.get(null);
			else {
				n = /* @__PURE__ */ new Map(), m5.set(e, n);
				for (var i = e.querySelectorAll("link[data-precedence],style[data-precedence]"), a = 0; a < i.length; a++) {
					var o = i[a];
					(o.nodeName === "LINK" || o.getAttribute("media") !== "not all") && (n.set(o.dataset.precedence, o), r = o);
				}
				r && n.set(null, r);
			}
			i = t.instance, o = i.getAttribute("data-precedence"), (a = n.get(o) || r) === r && n.set(null, i), n.set(o, i), this.count++, r = f5.bind(this), i.addEventListener("load", r), i.addEventListener("error", r), a ? a.parentNode.insertBefore(i, a.nextSibling) : (e = e.nodeType === 9 ? e.head : e).insertBefore(i, e.firstChild), t.state.loading |= 4;
		}
	}
	var _5 = {
		$$typeof: j,
		Provider: null,
		Consumer: null,
		_currentValue: pe,
		_currentValue2: pe,
		_threadCount: 0
	};
	function v5(e, t, n, r, i, a, o, s, c) {
		this.tag = 1, this.containerInfo = e, this.pingCache = this.current = this.pendingChildren = null, this.timeoutHandle = -1, this.callbackNode = this.next = this.pendingContext = this.context = this.cancelPendingCommit = null, this.callbackPriority = 0, this.expirationTimes = sn(-1), this.entangledLanes = this.shellSuspendCounter = this.errorRecoveryDisabledLanes = this.expiredLanes = this.warmLanes = this.pingedLanes = this.suspendedLanes = this.pendingLanes = 0, this.entanglements = sn(0), this.hiddenUpdates = sn(null), this.identifierPrefix = r, this.onUncaughtError = i, this.onCaughtError = a, this.onRecoverableError = o, this.pooledCache = null, this.pooledCacheLanes = 0, this.formState = c, this.transitionTypes = null, this.incompleteTransitions = /* @__PURE__ */ new Map();
	}
	function y5(e, t, n, r, i, a, o, s, c, l, u, d) {
		return e = new v5(e, t, n, o, c, l, u, d, s), t = 1, !0 === a && (t |= 24), a = nl(3, null, null, t), e.current = a, a.stateNode = e, t = td(), t.refCount++, e.pooledCache = t, t.refCount++, a.memoizedState = {
			element: r,
			isDehydrated: n,
			cache: t
		}, uf(a), e;
	}
	function b5(e, t, n, r, i, a) {
		i = function(e) {
			return e ? e = el : el;
		}(i), r.context === null ? r.context = i : r.pendingContext = i, r = ff(t), r.payload = { element: n }, (a = a === void 0 ? null : a) !== null && (r.callback = a), (n = pf(e, r, t)) !== null && (i4(n, e, t), mf(n, e, t));
	}
	function x5(e, t) {
		if ((e = e.memoizedState) !== null && e.dehydrated !== null) {
			var n = e.retryLane;
			e.retryLane = n !== 0 && n < t ? n : t;
		}
	}
	function S5(e, t) {
		x5(e, t), (e = e.alternate) && x5(e, t);
	}
	function C5(e) {
		if (e.tag === 13 || e.tag === 31) {
			var t = wc(e, 67108864);
			t !== null && i4(t, e, 67108864), S5(e, 67108864);
		}
	}
	function w5(e) {
		if (e.tag === 13 || e.tag === 31) {
			var t = t4();
			t = pn(t);
			var n = wc(e, t);
			n !== null && i4(n, e, t), S5(e, t);
		}
	}
	var T5 = !0;
	function E5(e, t, n, r) {
		var i = F.T;
		F.T = null;
		var a = I.p;
		try {
			I.p = 2, t7(e, t, n, r);
		} finally {
			I.p = a, F.T = i;
		}
	}
	function e7(e, t, n, r) {
		var i = F.T;
		F.T = null;
		var a = I.p;
		try {
			I.p = 8, t7(e, t, n, r);
		} finally {
			I.p = a, F.T = i;
		}
	}
	function t7(e, t, n, r) {
		if (T5) {
			var i = n7(r);
			if (i === null) p6(e, t, r, r7, n), m7(e, r);
			else if (g7(i, e, t, n, r)) r.stopPropagation();
			else if (m7(e, r), t & 4 && -1 < p7.indexOf(e)) {
				for (; i !== null;) {
					var a = nr(i);
					if (a !== null) switch (a.tag) {
						case 3:
							if ((a = a.stateNode).current.memoizedState.isDehydrated) {
								var o = tn(a.pendingLanes);
								if (o !== 0) {
									var s = a;
									for (s.pendingLanes |= 2, s.entangledLanes |= 2; o;) {
										var c = 1 << 31 - St(o);
										s.entanglements[1] |= c, o &= ~c;
									}
									x3(a), !(K & 6) && (p2 = ut() + 500, S3(0, !1));
								}
							}
							break;
						case 31:
						case 13: (s = wc(a, 2)) !== null && i4(s, a, 2), l4(), S5(a, 2);
					}
					if ((a = n7(r)) === null && p6(e, t, r, r7, n), a === i) break;
					i = a;
				}
				i !== null && r.stopPropagation();
			} else p6(e, t, r, null, n);
		}
	}
	function n7(e) {
		return e = _i(e), i7(e);
	}
	var r7 = null;
	function i7(e) {
		if (r7 = null, (e = tr(e)) !== null) {
			var t = o(e);
			if (t === null) e = null;
			else {
				var n = t.tag;
				if (n === 13) {
					if ((e = s(t)) !== null) return e;
					e = null;
				} else if (n === 31) {
					if ((e = c(t)) !== null) return e;
					e = null;
				} else if (n === 3) {
					if (t.stateNode.current.memoizedState.isDehydrated) return t.tag === 3 ? t.stateNode.containerInfo : null;
					e = null;
				} else t !== e && (e = null);
			}
		}
		return r7 = e, null;
	}
	function a7(e) {
		switch (e) {
			case "beforetoggle":
			case "cancel":
			case "click":
			case "close":
			case "contextmenu":
			case "copy":
			case "cut":
			case "auxclick":
			case "dblclick":
			case "dragend":
			case "dragstart":
			case "drop":
			case "focusin":
			case "focusout":
			case "input":
			case "invalid":
			case "keydown":
			case "keypress":
			case "keyup":
			case "mousedown":
			case "mouseup":
			case "paste":
			case "pause":
			case "play":
			case "pointercancel":
			case "pointerdown":
			case "pointerup":
			case "ratechange":
			case "reset":
			case "seeked":
			case "submit":
			case "toggle":
			case "touchcancel":
			case "touchend":
			case "touchstart":
			case "volumechange":
			case "change":
			case "selectionchange":
			case "textInput":
			case "compositionstart":
			case "compositionend":
			case "compositionupdate":
			case "beforeblur":
			case "afterblur":
			case "beforeinput":
			case "blur":
			case "fullscreenchange":
			case "fullscreenerror":
			case "focus":
			case "hashchange":
			case "popstate":
			case "select":
			case "selectstart": return 2;
			case "drag":
			case "dragenter":
			case "dragexit":
			case "dragleave":
			case "dragover":
			case "mousemove":
			case "mouseout":
			case "mouseover":
			case "pointermove":
			case "pointerout":
			case "pointerover":
			case "resize":
			case "scroll":
			case "touchmove":
			case "wheel":
			case "mouseenter":
			case "mouseleave":
			case "pointerenter":
			case "pointerleave": return 8;
			case "message": switch (dt()) {
				case ft: return 2;
				case pt: return 8;
				case mt:
				case ht: return 32;
				case gt: return 268435456;
				default: return 32;
			}
			default: return 32;
		}
	}
	var o7 = !1, s7 = null, c7 = null, l7 = null, u7 = /* @__PURE__ */ new Map(), d7 = /* @__PURE__ */ new Map(), f7 = [], p7 = "mousedown mouseup touchcancel touchend touchstart auxclick dblclick pointercancel pointerdown pointerup dragend dragstart drop compositionend compositionstart keydown keypress keyup input textInput copy cut paste click change contextmenu reset".split(" ");
	function m7(e, t) {
		switch (e) {
			case "focusin":
			case "focusout":
				s7 = null;
				break;
			case "dragenter":
			case "dragleave":
				c7 = null;
				break;
			case "mouseover":
			case "mouseout":
				l7 = null;
				break;
			case "pointerover":
			case "pointerout":
				u7.delete(t.pointerId);
				break;
			case "gotpointercapture":
			case "lostpointercapture": d7.delete(t.pointerId);
		}
	}
	function h7(e, t, n, r, i, a) {
		return e === null || e.nativeEvent !== a ? (e = {
			blockedOn: t,
			domEventName: n,
			eventSystemFlags: r,
			nativeEvent: a,
			targetContainers: [i]
		}, t !== null && (t = nr(t)) !== null && C5(t), e) : (e.eventSystemFlags |= r, t = e.targetContainers, i !== null && t.indexOf(i) === -1 && t.push(i), e);
	}
	function g7(e, t, n, r, i) {
		switch (t) {
			case "focusin": return s7 = h7(s7, e, t, n, r, i), !0;
			case "dragenter": return c7 = h7(c7, e, t, n, r, i), !0;
			case "mouseover": return l7 = h7(l7, e, t, n, r, i), !0;
			case "pointerover":
				var a = i.pointerId;
				return u7.set(a, h7(u7.get(a) || null, e, t, n, r, i)), !0;
			case "gotpointercapture": return a = i.pointerId, d7.set(a, h7(d7.get(a) || null, e, t, n, r, i)), !0;
		}
		return !1;
	}
	function _7(e) {
		var t = tr(e.target);
		if (t !== null) {
			var n = o(t);
			if (n !== null) {
				if ((t = n.tag) === 13) {
					if ((t = s(n)) !== null) {
						e.blockedOn = t, gn(e.priority, function() {
							w5(n);
						});
						return;
					}
				} else if (t === 31) {
					if ((t = c(n)) !== null) {
						e.blockedOn = t, gn(e.priority, function() {
							w5(n);
						});
						return;
					}
				} else if (t === 3 && n.stateNode.current.memoizedState.isDehydrated) {
					e.blockedOn = n.tag === 3 ? n.stateNode.containerInfo : null;
					return;
				}
			}
		}
		e.blockedOn = null;
	}
	function v7(e) {
		if (e.blockedOn !== null) return !1;
		for (var t = e.targetContainers; 0 < t.length;) {
			var n = n7(e.nativeEvent);
			if (n === null) {
				n = e.nativeEvent;
				var r = new n.constructor(n.type, n);
				gi = r, n.target.dispatchEvent(r), gi = null;
			} else return (t = nr(n)) !== null && C5(t), e.blockedOn = n, !1;
			t.shift();
		}
		return !0;
	}
	function y7(e, t, n) {
		v7(e) && n.delete(t);
	}
	function b7() {
		o7 = !1, s7 !== null && v7(s7) && (s7 = null), c7 !== null && v7(c7) && (c7 = null), l7 !== null && v7(l7) && (l7 = null), u7.forEach(y7), d7.forEach(y7);
	}
	function x7(e, n) {
		e.blockedOn === n && (e.blockedOn = null, o7 || (o7 = !0, t.unstable_scheduleCallback(t.unstable_NormalPriority, b7)));
	}
	var S7 = null;
	function C7(e) {
		S7 !== e && (S7 = e, t.unstable_scheduleCallback(t.unstable_NormalPriority, function() {
			S7 === e && (S7 = null);
			for (var t = 0; t < e.length; t += 3) {
				var n = e[t], r = e[t + 1], i = e[t + 2];
				if (typeof r != "function") {
					if (i7(r || n) === null) continue;
					break;
				}
				var a = nr(n);
				a !== null && (e.splice(t, 3), t -= 3, Ch(a, {
					pending: !0,
					data: i,
					method: n.method,
					action: r
				}, r, i));
			}
		}));
	}
	function w7(e) {
		function t(t) {
			return x7(t, e);
		}
		s7 !== null && x7(s7, e), c7 !== null && x7(c7, e), l7 !== null && x7(l7, e), u7.forEach(t), d7.forEach(t);
		for (var n = 0; n < f7.length; n++) {
			var r = f7[n];
			r.blockedOn === e && (r.blockedOn = null);
		}
		for (; 0 < f7.length && (n = f7[0]).blockedOn === null;) _7(n), n.blockedOn === null && f7.shift();
		if ((n = (e.ownerDocument || e).$$reactFormReplay) != null) for (r = 0; r < n.length; r += 3) {
			var i = n[r], a = n[r + 1], o = i[yn] || null;
			if (typeof a == "function") o || C7(n);
			else if (o) {
				var s = null;
				if (a && a.hasAttribute("formAction")) {
					if (i = a, o = a[yn] || null) s = o.formAction;
					else if (i7(i) !== null) continue;
				} else s = o.action;
				typeof s == "function" ? n[r + 1] = s : (n.splice(r, 3), r -= 3), C7(n);
			}
		}
	}
	function T7() {
		function e(e) {
			e.canIntercept && e.info === "react-transition" && e.intercept({
				handler: function() {
					return new Promise(function(e) {
						return i = e;
					});
				},
				focusReset: "manual",
				scroll: "manual"
			});
		}
		function t() {
			i !== null && (i(), i = null), r || setTimeout(n, 20);
		}
		function n() {
			if (!r && !navigation.transition) {
				var e = navigation.currentEntry;
				e && e.url != null && navigation.navigate(e.url, {
					state: e.getState(),
					info: "react-transition",
					history: "replace"
				});
			}
		}
		if (typeof navigation == "object") {
			var r = !1, i = null;
			return navigation.addEventListener("navigate", e), navigation.addEventListener("navigatesuccess", t), navigation.addEventListener("navigateerror", t), setTimeout(n, 100), function() {
				r = !0, navigation.removeEventListener("navigate", e), navigation.removeEventListener("navigatesuccess", t), navigation.removeEventListener("navigateerror", t), i !== null && (i(), i = null);
			};
		}
	}
	function E7(e) {
		this._internalRoot = e;
	}
	e9.prototype.render = E7.prototype.render = function(e) {
		var t = this._internalRoot;
		if (t === null) throw Error(a(409));
		b5(t.current, t4(), e, t, null, null);
	}, e9.prototype.unmount = E7.prototype.unmount = function() {
		var e = this._internalRoot;
		if (e !== null) {
			this._internalRoot = null;
			var t = e.containerInfo;
			b5(e.current, 2, null, e, null, null), l4(), t[bn] = null;
		}
	};
	function e9(e) {
		this._internalRoot = e;
	}
	e9.prototype.unstable_scheduleHydration = function(e) {
		if (e) {
			var t = hn();
			e = {
				blockedOn: null,
				target: e,
				priority: t
			};
			for (var n = 0; n < f7.length && t !== 0 && t < f7[n].priority; n++);
			f7.splice(n, 0, e), n === 0 && _7(e);
		}
	};
	var t9 = r.version;
	if (t9 !== "19.3.1") throw Error(a(527, t9, "19.3.1"));
	I.findDOMNode = function(e) {
		var t = e._reactInternals;
		if (t === void 0) throw typeof e.render == "function" ? Error(a(188)) : (e = Object.keys(e).join(","), Error(a(268, e)));
		return e = u(t), e = e === null ? null : d(e), e = e === null ? null : e.stateNode;
	};
	var n9 = {
		bundleType: 0,
		version: "19.3.1",
		rendererPackageName: "react-dom",
		currentDispatcherRef: F,
		reconcilerVersion: "19.3.1"
	};
	if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u") {
		var r9 = __REACT_DEVTOOLS_GLOBAL_HOOK__;
		if (!r9.isDisabled && r9.supportsFiber) try {
			yt = r9.inject(n9), bt = r9;
		} catch {}
	}
	e.createRoot = function(e, t) {
		if (!e || e.nodeType !== 1 && e.nodeType !== 9 && e.nodeType !== 11) throw Error(a(299));
		var n = !1, r = "", i = yg, o = bg, s = xg;
		return t != null && (!0 === t.unstable_strictMode && (n = !0), t.identifierPrefix !== void 0 && (r = t.identifierPrefix), t.onUncaughtError !== void 0 && (i = t.onUncaughtError), t.onCaughtError !== void 0 && (o = t.onCaughtError), t.onRecoverableError !== void 0 && (s = t.onRecoverableError)), t = y5(e, 1, !1, null, null, n, r, null, i, o, s, T7), e[bn] = t.current, d6(e), new E7(t);
	};
})), mr = (/* @__PURE__ */ e(((e, t) => {
	function n() {
		if (typeof __REACT_DEVTOOLS_GLOBAL_HOOK__ < "u" && typeof __REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE == "function") try {
			__REACT_DEVTOOLS_GLOBAL_HOOK__.checkDCE(n);
		} catch (e) {
			console.error(e);
		}
	}
	n(), t.exports = pr();
})))(), hr = 1e4;
function gr(e, t, n) {
	let r = [];
	if (!t) return {
		matches: r,
		visible: e
	};
	let i = t.toLowerCase(), a = [], o = 0;
	for (let t = 0; t < e.length; t++) if (e[t].text.toLowerCase().includes(i) && (r.push(e[t]), n)) for (o = Math.max(o, t - 2); o <= t + 2 && o < e.length;) a.push(e[o++]);
	return {
		matches: r,
		visible: n ? a : r
	};
}
var B = 128;
function _r(e, t) {
	let n = [];
	for (let t of e) {
		let e = Math.floor((t.number - 1) / B), r = n.at(-1);
		r?.id === e ? r.lines.push(t) : n.push({
			id: e,
			lines: [t]
		});
	}
	let r = t && Math.floor((t.number - 1) / B), i = (e) => n.map((i, a) => /* @__PURE__ */ x.jsx(yr, {
		lines: i.lines,
		last: a === n.length - 1,
		numbers: e,
		active: !e && i.id === r ? t : void 0
	}, i.id));
	return {
		numbers: i(!0),
		text: i(!1)
	};
}
function vr(e) {
	return e.map((e) => e.text).join("\n");
}
var yr = r.memo(function({ lines: e, numbers: t, last: n, active: r }) {
	if (r) {
		let t = e.indexOf(r);
		return /* @__PURE__ */ x.jsxs("span", { children: [
			t > 0 && vr(e.slice(0, t)) + "\n",
			/* @__PURE__ */ x.jsx("mark", { children: r.text }),
			t < e.length - 1 && "\n" + vr(e.slice(t + 1)),
			!n && "\n"
		] });
	}
	let i = t ? e.map((e) => e.number).join("\n") : vr(e);
	return /* @__PURE__ */ x.jsx("span", { children: n ? i : i + "\n" });
}, (e, t) => e.numbers === t.numbers && e.last === t.last && e.active === t.active && e.lines.length === t.lines.length && e.lines.every((e, n) => e === t.lines[n]));
function br({ config: e, transport: t, onBack: n }) {
	let [i, o] = r.useState([]), [s, c] = r.useState(e.tail ?? 1e3), [l, u] = r.useState(""), [f, p] = r.useState(!1), [m, h] = r.useState(), [g, _] = r.useState(!0), [v, y] = r.useState(null), [b, S] = r.useState(null), [C, w] = r.useState(!1), [T, E] = r.useState("connecting"), [D, O] = r.useState(""), [ee, k] = r.useState(0), [A, j] = r.useState(null), te = r.useRef([]), ne = r.useRef(0), N = r.useRef(null), P = r.useRef(null), re = e.appId || "";
	function oe() {
		N.current !== null && cancelAnimationFrame(N.current), N.current = null, te.current = [], ne.current = 0, o([]), h(void 0), y(null), S(null);
	}
	r.useEffect(() => {
		if (oe(), E("connecting"), O(""), j(null), !re || !e.namespace) {
			E("error"), O("An application and namespace are required to view driver logs.");
			return;
		}
		let n = !0, r = !1, i = !1, a;
		function c() {
			if (N.current = null, !n) return;
			let e = te.current, t = e.length === 1e4 ? ne.current % hr : 0;
			o(t ? e.slice(t).concat(e.slice(0, t)) : e.slice());
		}
		function l() {
			n && (i = !0, E("live"), O(""));
		}
		function u(e) {
			if (!n) return;
			let t = typeof e.data == "string" ? e.data : String(e.data), r = t.split(/\r?\n/);
			t.endsWith("\n") && r.pop();
			for (let e of r) {
				let t = ne.current % hr;
				te.current[t] = {
					number: ++ne.current,
					text: e
				};
			}
			N.current === null && (N.current = requestAnimationFrame(c));
		}
		function f() {
			n && (r = !0, E("error"), O("The log connection failed. Check your connection and try reconnecting."));
		}
		function p(e) {
			n && (e.code === 1008 ? (E("error"), O("Logs are unavailable for this application, or you do not have access.")) : e.code === 1011 || e.code !== 1e3 && e.code !== 1005 ? (E("error"), O(i ? "The log stream was interrupted. Reconnect to try again." : "The log stream could not be opened. The logs may be unavailable, you may not have access, or the service may be unreachable.")) : r || (E("closed"), O("The log stream has ended. Reconnect to load the latest available logs.")), N.current !== null && (cancelAnimationFrame(N.current), c()));
		}
		try {
			a = t.openLogs(e.namespace, re, s, e.driverUid);
		} catch (e) {
			E("error"), O(d(e));
			return;
		}
		return a.addEventListener("open", l), a.addEventListener("message", u), a.addEventListener("error", f), a.addEventListener("close", p), () => {
			n = !1, a.removeEventListener("open", l), a.removeEventListener("message", u), a.removeEventListener("error", f), a.removeEventListener("close", p), N.current !== null && cancelAnimationFrame(N.current), N.current = null, a.close();
		};
	}, [
		re,
		e.namespace,
		e.driverUid,
		s,
		ee,
		t
	]);
	let se = i.at(-1)?.number ?? 0, ce = se - i.length, le = v?.lines ?? i, { visible: ue, matches: de } = r.useMemo(() => gr(le, l, f), [
		le,
		l,
		f
	]), fe = m === void 0 ? -1 : de.findIndex((e) => e.number === m), F = de[fe], { text: I, numbers: pe } = r.useMemo(() => _r(ue, F), [ue, F]);
	function me() {
		let e = P.current, t = e?.querySelector("mark");
		if (!e || !t) return;
		let n = t.getBoundingClientRect();
		e.scrollTop += n.top - e.getBoundingClientRect().top - Math.max(0, (e.clientHeight - n.height) / 2), e.scrollLeft = 0;
	}
	r.useLayoutEffect(() => {
		F && me();
	}, [
		F,
		f,
		C
	]);
	function he(e) {
		if (!de.length) return;
		let t = de[((fe === -1 && e === -1 ? 0 : fe) + e + de.length) % de.length];
		v || _(!1), t === F ? me() : h(t.number);
	}
	r.useLayoutEffect(() => {
		g && !v && P.current && (P.current.scrollTop = P.current.scrollHeight);
	}, [
		ue,
		g,
		v,
		C
	]);
	async function ge() {
		try {
			await navigator.clipboard.writeText(vr(ue)), j(`${ue.length.toLocaleString()} visible log lines copied.`);
		} catch {
			j("Copy is unavailable in this browser. You can download the logs instead.");
		}
	}
	let _e = [.../* @__PURE__ */ new Set([
		100,
		1e3,
		5e3,
		hr,
		-1,
		s
	])], L = a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(e.namespace)}`);
	return /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
		e.embedded ? /* @__PURE__ */ x.jsxs("button", {
			className: "back-link",
			onClick: n,
			children: [/* @__PURE__ */ x.jsx(M, { name: "back" }), "Applications"]
		}) : /* @__PURE__ */ x.jsxs("a", {
			className: "back-link",
			href: L,
			children: [/* @__PURE__ */ x.jsx(M, { name: "back" }), "Applications"]
		}),
		/* @__PURE__ */ x.jsxs("header", {
			className: "page-heading logs-heading",
			children: [/* @__PURE__ */ x.jsxs("div", { children: [
				/* @__PURE__ */ x.jsx("div", {
					className: "eyebrow",
					children: "DRIVER OUTPUT"
				}),
				/* @__PURE__ */ x.jsxs("h1", {
					tabIndex: -1,
					children: ["Application logs", /* @__PURE__ */ x.jsx("span", {
						className: "heading-dot",
						children: "."
					})]
				}),
				/* @__PURE__ */ x.jsxs("p", {
					className: "log-identity",
					children: [
						/* @__PURE__ */ x.jsx("span", { children: re || "No application selected" }),
						/* @__PURE__ */ x.jsx("span", {
							className: "identity-divider",
							children: "/"
						}),
						/* @__PURE__ */ x.jsx("span", { children: e.namespace })
					]
				})
			] }), /* @__PURE__ */ x.jsxs("span", {
				className: `connection-badge connection-${T}`,
				role: "status",
				children: [/* @__PURE__ */ x.jsx("span", { className: "status-dot" }), T === "live" ? "Live stream" : T === "connecting" ? "Connecting" : T === "closed" ? "Stream ended" : "Disconnected"]
			})]
		}),
		/* @__PURE__ */ x.jsxs("div", {
			className: "log-controls",
			children: [/* @__PURE__ */ x.jsxs("div", {
				className: "log-controls-group",
				children: [/* @__PURE__ */ x.jsxs("label", {
					className: "tail-control",
					htmlFor: "console-tail",
					children: ["Initial lines", /* @__PURE__ */ x.jsx("select", {
						id: "console-tail",
						value: s,
						onChange: (e) => c(Number(e.target.value)),
						children: _e.map((e) => /* @__PURE__ */ x.jsx("option", {
							value: e,
							children: e <= 0 ? "All available" : e.toLocaleString()
						}, e))
					})]
				}), /* @__PURE__ */ x.jsxs("button", {
					className: `button button-secondary ${g ? "" : "button-active"}`,
					onClick: () => {
						g || h(void 0), _((e) => !e);
					},
					"aria-pressed": !g,
					children: [/* @__PURE__ */ x.jsx(M, { name: g ? "pause" : "play" }), g ? "Pause auto-scroll" : "Resume auto-scroll"]
				})]
			}), /* @__PURE__ */ x.jsxs("div", {
				className: "log-controls-group",
				children: [
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						"aria-pressed": !!v,
						onClick: () => {
							v && g && h(void 0), y(v ? null : {
								lines: i,
								lastNumber: se,
								dropped: ce
							});
						},
						children: v ? "Return to live output" : "Freeze reading view"
					}),
					/* @__PURE__ */ x.jsxs("button", {
						className: "button button-secondary",
						onClick: () => k((e) => e + 1),
						disabled: T === "connecting",
						children: [/* @__PURE__ */ x.jsx(M, { name: "refresh" }), "Reconnect"]
					}),
					/* @__PURE__ */ x.jsxs("button", {
						className: "button button-secondary",
						onClick: () => void ge(),
						disabled: !ue.length,
						children: [/* @__PURE__ */ x.jsx(M, { name: "copy" }), "Copy visible"]
					}),
					/* @__PURE__ */ x.jsxs("button", {
						className: "button button-secondary",
						onClick: function() {
							ie(vr(i), `${re.replace(/[^a-zA-Z0-9_.-]/g, "_") || "application"}.log`);
						},
						disabled: !i.length,
						children: [/* @__PURE__ */ x.jsx(M, { name: "download" }), "Download live buffer"]
					}),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						disabled: !ue.length,
						onClick: () => S(vr(ue)),
						children: "Prepare excerpt"
					})
				]
			})]
		}),
		v && /* @__PURE__ */ x.jsxs("p", {
			className: "notice notice-info",
			children: [
				"Reading view frozen.",
				" ",
				(se - v.lastNumber).toLocaleString(),
				" new lines received · ",
				(ce - v.dropped).toLocaleString(),
				" live-buffer lines discarded since freezing. Search and Copy visible use this snapshot."
			]
		}),
		D && /* @__PURE__ */ x.jsxs("div", {
			className: `notice ${T === "error" ? "notice-warning" : "notice-info"}`,
			role: T === "error" ? "alert" : "status",
			children: [/* @__PURE__ */ x.jsx(M, { name: T === "error" ? "alert" : "check" }), /* @__PURE__ */ x.jsx("span", { children: D })]
		}),
		A && /* @__PURE__ */ x.jsxs("div", {
			className: "notice notice-info",
			role: "status",
			children: [/* @__PURE__ */ x.jsx("span", { children: A }), /* @__PURE__ */ x.jsx("button", {
				className: "icon-button",
				"aria-label": "Dismiss notification",
				onClick: () => j(null),
				children: /* @__PURE__ */ x.jsx(M, { name: "close" })
			})]
		}),
		/* @__PURE__ */ x.jsxs("section", {
			className: "log-card",
			"aria-label": "Driver logs",
			children: [
				/* @__PURE__ */ x.jsxs("div", {
					className: "log-toolbar",
					children: [/* @__PURE__ */ x.jsxs("div", {
						className: "terminal-label",
						children: [
							/* @__PURE__ */ x.jsx(M, { name: "terminal" }),
							/* @__PURE__ */ x.jsx("span", { children: "Driver logs" }),
							/* @__PURE__ */ x.jsx("span", { className: "terminal-dot" })
						]
					}), /* @__PURE__ */ x.jsxs("div", {
						className: "log-search-controls",
						children: [
							/* @__PURE__ */ x.jsxs("label", {
								className: "search-field log-search",
								children: [
									/* @__PURE__ */ x.jsx(M, { name: "search" }),
									/* @__PURE__ */ x.jsx("span", {
										className: "sr-only",
										children: "Search logs"
									}),
									/* @__PURE__ */ x.jsx("input", {
										type: "search",
										placeholder: "Find in logs…",
										value: l,
										onChange: (e) => {
											h(void 0), u(e.target.value);
										},
										onKeyDown: (e) => {
											e.key === "Enter" && !e.nativeEvent.isComposing && (e.preventDefault(), he(e.shiftKey ? -1 : 1));
										}
									})
								]
							}),
							/* @__PURE__ */ x.jsxs("label", {
								className: "wrap-control",
								children: [/* @__PURE__ */ x.jsx("input", {
									type: "checkbox",
									checked: C,
									onChange: (e) => w(e.target.checked)
								}), "Wrap lines"]
							}),
							/* @__PURE__ */ x.jsx("button", {
								className: "log-clear",
								onClick: oe,
								disabled: !i.length,
								children: "Clear"
							})
						]
					})]
				}),
				l && /* @__PURE__ */ x.jsxs("div", {
					className: "log-matches",
					children: [/* @__PURE__ */ x.jsxs("label", {
						className: "wrap-control",
						children: [/* @__PURE__ */ x.jsx("input", {
							type: "checkbox",
							checked: f,
							onChange: (e) => p(e.target.checked)
						}), "Show 2 lines before and after"]
					}), /* @__PURE__ */ x.jsxs("div", {
						className: "log-match-controls",
						children: [
							/* @__PURE__ */ x.jsx("span", { children: F ? `${fe + 1} of ${de.length} · Line ${F.number}` : `${de.length} matching ${de.length === 1 ? "line" : "lines"}` }),
							/* @__PURE__ */ x.jsx("span", {
								className: "sr-only",
								"aria-live": "polite",
								children: F && `Selected log line ${F.number}`
							}),
							/* @__PURE__ */ x.jsx("button", {
								"aria-label": "Previous match",
								title: "Previous match (Shift + Enter)",
								disabled: !de.length,
								onClick: () => he(-1),
								children: /* @__PURE__ */ x.jsx(M, { name: "back" })
							}),
							/* @__PURE__ */ x.jsx("button", {
								"aria-label": "Next match",
								title: "Next match (Enter)",
								disabled: !de.length,
								onClick: () => he(1),
								children: /* @__PURE__ */ x.jsx(M, { name: "arrow" })
							})
						]
					})]
				}),
				/* @__PURE__ */ x.jsx("div", {
					ref: P,
					className: `log-viewport ${C ? "log-wrap" : ""}`,
					tabIndex: 0,
					"aria-label": "Log output",
					onScroll: () => {
						let e = P.current;
						e && g && !v && e.scrollHeight - e.scrollTop - e.clientHeight > 40 && _(!1);
					},
					children: ue.length ? /* @__PURE__ */ x.jsxs("div", {
						className: "log-content",
						children: [/* @__PURE__ */ x.jsx("pre", {
							className: "log-numbers",
							"aria-hidden": "true",
							children: pe
						}), /* @__PURE__ */ x.jsx("pre", {
							className: "log-text",
							"data-testid": "log-text",
							children: I
						})]
					}) : /* @__PURE__ */ x.jsx("div", {
						className: "log-empty",
						children: l ? /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
							/* @__PURE__ */ x.jsx(M, { name: "search" }),
							/* @__PURE__ */ x.jsx("strong", { children: "No matching log lines" }),
							/* @__PURE__ */ x.jsx("span", { children: v ? "Try another search in this frozen snapshot." : "Try another search. New lines continue to arrive." })
						] }) : /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
							/* @__PURE__ */ x.jsx(M, { name: "terminal" }),
							/* @__PURE__ */ x.jsx("strong", { children: T === "connecting" ? "Opening the log stream…" : T === "live" ? "Waiting for log output" : "No log lines to display" }),
							/* @__PURE__ */ x.jsx("span", { children: T === "live" ? "New lines will appear here as the driver writes them." : "Use Reconnect to request available driver logs." })
						] })
					})
				}),
				/* @__PURE__ */ x.jsxs("div", {
					className: "log-footer",
					children: [/* @__PURE__ */ x.jsxs("span", { children: [
						l ? `${de.length.toLocaleString()} matching` : `${ue.length.toLocaleString()} visible`,
						l && f && ` + ${(ue.length - de.length).toLocaleString()} context`,
						" ",
						"/ ",
						le.length.toLocaleString(),
						" ",
						v ? "snapshot" : "buffered",
						" lines",
						ce > 0 ? ` · ${ce.toLocaleString()} older lines discarded` : ""
					] }), /* @__PURE__ */ x.jsxs("span", { children: [
						v ? "Reading view frozen" : g ? "Following output" : "Auto-scroll paused",
						" ",
						"· Buffer limit ",
						hr.toLocaleString()
					] })]
				})
			]
		}),
		/* @__PURE__ */ x.jsx("p", {
			className: "log-help",
			children: "Press Enter or Shift + Enter in search to jump to the next or previous matching line. Copy visible and Prepare excerpt include any surrounding lines shown in the reading view. Download live buffer includes all currently buffered lines, including lines hidden by search, and uses the application ID in its filename. Prepare excerpt lets you review and mask a bounded selection locally. Changing the tail limit, reconnecting or clearing starts a fresh buffer and ends a frozen reading view."
		}),
		b !== null && /* @__PURE__ */ x.jsx(ae, {
			text: b,
			onClose: () => S(null)
		})
	] });
}
// src/Runs.tsx
var xr = {
	q: "",
	from: "",
	to: ""
};
function Sr(e) {
	if (!e) return "—";
	let t = new Date(e);
	return Number.isNaN(t.getTime()) ? "—" : t.toISOString().slice(0, 19).replace("T", " ") + " UTC";
}
function Cr(e) {
	return e.disappeared_at ? "No longer observed" : "Seen in latest collection";
}
function wr(e) {
	return e?.endsWith("Z") ? e.slice(0, -1).replace("T", " ") + " UTC" : Sr(e);
}
function Tr({ pinned: e, other: t, onClose: n }) {
	let [i, a] = r.useState(!1), o = [
		[
			"Last status",
			e.status,
			t.status
		],
		[
			"Pod observation",
			Cr(e),
			Cr(t)
		],
		[
			"Spark version",
			e.spark_version,
			t.spark_version
		],
		[
			"Image",
			e.image,
			t.image
		],
		[
			"Application ID",
			e.app_id,
			t.app_id
		],
		[
			"Driver pod",
			e.driver_pod,
			t.driver_pod
		],
		[
			"Created",
			wr(e.created_at),
			wr(t.created_at)
		],
		[
			"First seen",
			wr(e.first_seen),
			wr(t.first_seen)
		],
		[
			"Last seen",
			wr(e.last_seen),
			wr(t.last_seen)
		],
		[
			"No longer observed since",
			wr(e.disappeared_at),
			wr(t.disappeared_at)
		]
	], s = o.filter(([, e, t]) => e !== t);
	return /* @__PURE__ */ x.jsxs(N, {
		title: "Compare recorded runs",
		className: "runs-comparison",
		onClose: n,
		children: [
			/* @__PURE__ */ x.jsxs("p", {
				className: "muted",
				children: [
					"Recorded snapshots in ",
					/* @__PURE__ */ x.jsx("strong", { children: e.namespace }),
					". Observation times reflect collector checks. They do not measure execution time."
				]
			}),
			/* @__PURE__ */ x.jsxs("div", {
				className: "runs-differences",
				children: [/* @__PURE__ */ x.jsxs("strong", { children: [
					s.length,
					" of ",
					o.length,
					" fields differ"
				] }), /* @__PURE__ */ x.jsxs("label", { children: [/* @__PURE__ */ x.jsx("input", {
					type: "checkbox",
					checked: i,
					onChange: (e) => a(e.target.checked)
				}), "Differences only"] })]
			}),
			/* @__PURE__ */ x.jsxs("table", { children: [
				/* @__PURE__ */ x.jsx("caption", {
					className: "sr-only",
					children: "Recorded driver metadata"
				}),
				/* @__PURE__ */ x.jsx("thead", { children: /* @__PURE__ */ x.jsxs("tr", { children: [/* @__PURE__ */ x.jsx("th", {
					scope: "col",
					children: "Run"
				}), [e, t].map((e, t) => /* @__PURE__ */ x.jsxs("th", {
					scope: "col",
					children: [
						/* @__PURE__ */ x.jsx("span", { children: t ? "Selected" : "Pinned" }),
						e.name,
						/* @__PURE__ */ x.jsx("small", {
							className: "mono",
							children: e.uid
						})
					]
				}, e.uid))] }) }),
				/* @__PURE__ */ x.jsx("tbody", { children: (i ? s : o).map(([e, t, n]) => /* @__PURE__ */ x.jsxs("tr", {
					className: t === n ? void 0 : "runs-different",
					children: [
						/* @__PURE__ */ x.jsxs("th", {
							scope: "row",
							children: [e, t !== n && /* @__PURE__ */ x.jsx("span", {
								className: "sr-only",
								children: " (different)"
							})]
						}),
						/* @__PURE__ */ x.jsx("td", { children: t || "—" }),
						/* @__PURE__ */ x.jsx("td", { children: n || "—" })
					]
				}, e)) })
			] })
		]
	});
}
function Er({ config: e, transport: t, namespaceEditable: n, onNamespaceChange: i }) {
	let [a, o] = r.useState(e.namespace), [s, l] = r.useState(""), [u, f] = r.useState("all"), [p, m] = r.useState(xr), [h, g] = r.useState(xr), _ = p.from && p.to && p.from > p.to, v = p.q.trim() !== h.q || p.from !== h.from || p.to !== h.to, [y, b] = r.useState([]), [S, C] = r.useState(null), [w, T] = r.useState(!1), [E, D] = r.useState(null), [O, ee] = r.useState(), [k, A] = r.useState(null), [j, te] = r.useState(null), [ne, P] = r.useState(null), [re, ie] = r.useState(null), ae = r.useRef(null), oe = !!(e.runsEnabled && t.listRuns), se = r.useCallback(async (n) => {
		n && ae.current || (ae.current?.abort(), ae.current = new AbortController());
		let r = ae.current;
		if (oe && t.listRuns) {
			T(!0), D(null), !n && t.runsConfig && t.runsConfig(r.signal).then((t) => {
				r.signal.aborted || ie(t.collection?.find((t) => t.namespace === e.namespace) ?? null);
			}).catch(() => {
				r.signal.aborted || ie(null);
			});
			try {
				let i = await t.listRuns({
					namespace: e.namespace,
					status: s,
					presence: u,
					...h,
					limit: 50,
					cursor: n,
					signal: r.signal
				});
				if (r.signal.aborted) return;
				b((e) => {
					let t = new Map((n ? e : []).map((e) => [`${e.namespace}/${e.uid}`, e]));
					for (let e of i.items) t.set(`${e.namespace}/${e.uid}`, e);
					return [...t.values()];
				}), C(i.next_cursor);
			} catch (e) {
				r.signal.aborted || (D(d(e)), ee(n));
			} finally {
				r.signal.aborted || T(!1);
			}
		}
	}, [
		e.namespace,
		s,
		u,
		h,
		t,
		oe
	]);
	return r.useEffect(() => {
		te(null);
	}, [e.namespace]), r.useEffect(() => (b([]), C(null), A(null), P(null), o(e.namespace), se(), () => ae.current?.abort()), [se, e.namespace]), oe ? /* @__PURE__ */ x.jsxs(x.Fragment, { children: [
		/* @__PURE__ */ x.jsxs("header", {
			className: "page-heading",
			children: [/* @__PURE__ */ x.jsxs("div", { children: [
				/* @__PURE__ */ x.jsx("div", {
					className: "eyebrow",
					children: "SPARK ON KUBERNETES"
				}),
				/* @__PURE__ */ x.jsxs("h1", { children: ["Recorded runs", /* @__PURE__ */ x.jsx("span", {
					className: "heading-dot",
					children: "."
				})] }),
				/* @__PURE__ */ x.jsx("p", {
					className: "page-description",
					children: "Keep a record after pods are removed. Status is the last observed phase."
				})
			] }), /* @__PURE__ */ x.jsxs("button", {
				className: "button button-secondary refresh-button",
				disabled: w,
				onClick: () => {
					te(null), se();
				},
				children: [/* @__PURE__ */ x.jsx(M, {
					name: "refresh",
					className: w ? "spinning" : ""
				}), "Refresh"]
			})]
		}),
		/* @__PURE__ */ x.jsxs("div", {
			className: "scope-bar",
			children: [n ? /* @__PURE__ */ x.jsxs("form", {
				className: "namespace-form",
				onSubmit: (e) => {
					e.preventDefault(), a.trim() && i(a.trim());
				},
				children: [
					/* @__PURE__ */ x.jsxs("label", {
						htmlFor: "runs-namespace",
						children: [/* @__PURE__ */ x.jsx(M, { name: "layers" }), "Namespace"]
					}),
					/* @__PURE__ */ x.jsx("input", {
						id: "runs-namespace",
						value: a,
						onChange: (e) => o(e.target.value),
						required: !0,
						maxLength: 63,
						pattern: "[a-z0-9](([a-z0-9]|-)*[a-z0-9])?",
						autoComplete: "off",
						spellCheck: !1
					}),
					/* @__PURE__ */ x.jsx("button", {
						className: "button button-small button-secondary",
						type: "submit",
						disabled: !a.trim() || a.trim() === e.namespace,
						children: "Apply"
					})
				]
			}) : /* @__PURE__ */ x.jsxs("span", {
				className: "namespace-label",
				children: ["Namespace ", /* @__PURE__ */ x.jsx("strong", { children: e.namespace })]
			}), /* @__PURE__ */ x.jsx("span", {
				className: "muted",
				children: "Read-only metadata · refreshed on request"
			})]
		}),
		re?.namespace === e.namespace && !re.fresh && /* @__PURE__ */ x.jsxs("div", {
			className: "notice notice-warning",
			role: "status",
			children: [/* @__PURE__ */ x.jsx(M, { name: "alert" }), /* @__PURE__ */ x.jsxs("span", { children: [
				/* @__PURE__ */ x.jsxs("strong", { children: [
					"Collection for ",
					re.namespace,
					" is stale."
				] }),
				" ",
				"Records may not reflect current pods. Last successful collection:",
				" ",
				re.last_success ? Sr(re.last_success) : "never",
				re.last_error && ` · last error: ${re.last_error.replace(/_/g, " ")}`,
				"."
			] })]
		}),
		/* @__PURE__ */ x.jsxs("section", {
			className: "applications-card",
			"aria-label": "Recorded runs",
			children: [
				/* @__PURE__ */ x.jsxs("div", {
					className: "table-toolbar runs-toolbar",
					children: [/* @__PURE__ */ x.jsx("h2", { children: "Run history" }), /* @__PURE__ */ x.jsxs("div", {
						className: "table-filters runs-filters",
						children: [
							/* @__PURE__ */ x.jsx("label", {
								htmlFor: "runs-status",
								children: "Last status"
							}),
							/* @__PURE__ */ x.jsxs("select", {
								id: "runs-status",
								value: s,
								onChange: (e) => l(e.target.value),
								children: [/* @__PURE__ */ x.jsx("option", {
									value: "",
									children: "All statuses"
								}), [
									"Pending",
									"Running",
									"Succeeded",
									"Failed",
									"Unknown"
								].map((e) => /* @__PURE__ */ x.jsx("option", { children: e }, e))]
							}),
							/* @__PURE__ */ x.jsx("label", {
								htmlFor: "runs-presence",
								children: "Pod observation"
							}),
							/* @__PURE__ */ x.jsxs("select", {
								id: "runs-presence",
								value: u,
								onChange: (e) => f(e.target.value),
								children: [
									/* @__PURE__ */ x.jsx("option", {
										value: "all",
										children: "All records"
									}),
									/* @__PURE__ */ x.jsx("option", {
										value: "present",
										children: "Seen in latest collection"
									}),
									/* @__PURE__ */ x.jsx("option", {
										value: "missing",
										children: "No longer observed"
									})
								]
							})
						]
					})]
				}),
				/* @__PURE__ */ x.jsxs("form", {
					className: "runs-search",
					role: "search",
					"aria-label": "Recorded runs",
					onSubmit: (e) => {
						e.preventDefault(), _ || g({
							...p,
							q: p.q.trim()
						});
					},
					children: [
						/* @__PURE__ */ x.jsxs("label", {
							className: "runs-query",
							children: ["Application ID or name", /* @__PURE__ */ x.jsx("input", {
								type: "search",
								maxLength: 256,
								placeholder: "Search recorded applications",
								spellCheck: !1,
								autoComplete: "off",
								value: p.q,
								onChange: (e) => m({
									...p,
									q: e.target.value
								})
							})]
						}),
						/* @__PURE__ */ x.jsxs("label", { children: ["First seen from (UTC)", /* @__PURE__ */ x.jsx("input", {
							type: "date",
							max: "9999-12-31",
							value: p.from,
							onChange: (e) => m({
								...p,
								from: e.target.value
							})
						})] }),
						/* @__PURE__ */ x.jsxs("label", { children: ["First seen through (UTC)", /* @__PURE__ */ x.jsx("input", {
							type: "date",
							max: "9999-12-31",
							value: p.to,
							"aria-invalid": !!_,
							"aria-describedby": _ ? "runs-date-error" : void 0,
							onChange: (e) => m({
								...p,
								to: e.target.value
							})
						})] }),
						/* @__PURE__ */ x.jsxs("div", {
							className: "runs-actions",
							children: [/* @__PURE__ */ x.jsxs("button", {
								type: "submit",
								className: "button button-secondary",
								disabled: !!_,
								children: [/* @__PURE__ */ x.jsx(M, { name: "search" }), "Search"]
							}), /* @__PURE__ */ x.jsx("button", {
								type: "button",
								className: "button button-secondary",
								onClick: () => {
									m(xr), g(xr), l(""), f("all");
								},
								children: "Reset filters"
							})]
						}),
						_ ? /* @__PURE__ */ x.jsx("p", {
							id: "runs-date-error",
							role: "alert",
							children: "The end date must be on or after the start date."
						}) : v ? /* @__PURE__ */ x.jsx("p", {
							className: "muted",
							role: "status",
							children: "Select Search to apply changes."
						}) : null
					]
				}),
				j && /* @__PURE__ */ x.jsxs("div", {
					className: "runs-pinned",
					children: [/* @__PURE__ */ x.jsxs("div", {
						role: "status",
						children: [
							/* @__PURE__ */ x.jsxs("strong", { children: ["Pinned for comparison · ", j.name] }),
							/* @__PURE__ */ x.jsx("div", {
								className: "mono",
								children: j.uid
							}),
							"Choose another run. This snapshot stays pinned across filters until you refresh."
						]
					}), /* @__PURE__ */ x.jsx("button", {
						type: "button",
						className: "button button-secondary button-small",
						onClick: () => te(null),
						children: "Clear pin"
					})]
				}),
				E && /* @__PURE__ */ x.jsxs("div", {
					className: "notice notice-error",
					role: "alert",
					children: [/* @__PURE__ */ x.jsx("p", { children: E }), /* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						disabled: w,
						onClick: () => void se(O),
						children: "Retry"
					})]
				}),
				w && !y.length && /* @__PURE__ */ x.jsxs("div", {
					className: "empty-state",
					role: "status",
					children: [/* @__PURE__ */ x.jsx("span", { className: "loading-ring" }), "Loading recorded runs…"]
				}),
				!w && !E && !y.length && /* @__PURE__ */ x.jsxs("div", {
					className: "empty-state",
					role: "status",
					children: [/* @__PURE__ */ x.jsx("h3", { children: "No recorded runs" }), /* @__PURE__ */ x.jsx("p", { children: "Try another filter or refresh after the recorder observes a driver pod." })]
				}),
				y.length > 0 && /* @__PURE__ */ x.jsx("div", {
					className: "table-scroll",
					children: /* @__PURE__ */ x.jsxs("table", {
						className: "application-table",
						children: [
							/* @__PURE__ */ x.jsxs("caption", {
								className: "sr-only",
								children: [
									"Recorded runs in ",
									e.namespace,
									"; status is the last observed phase."
								]
							}),
							/* @__PURE__ */ x.jsx("thead", { children: /* @__PURE__ */ x.jsxs("tr", { children: [
								/* @__PURE__ */ x.jsx("th", { children: "Compare" }),
								/* @__PURE__ */ x.jsx("th", { children: "Application" }),
								/* @__PURE__ */ x.jsx("th", { children: "Last status" }),
								/* @__PURE__ */ x.jsx("th", { children: "Pod observation" }),
								/* @__PURE__ */ x.jsx("th", { children: "First seen" }),
								/* @__PURE__ */ x.jsx("th", { children: "Last seen" })
							] }) }),
							/* @__PURE__ */ x.jsx("tbody", { children: y.map((t) => {
								let n = j && j.uid === t.uid && j.namespace === t.namespace, r = n ? "Unpin" : j ? "Compare" : "Pin";
								return /* @__PURE__ */ x.jsxs("tr", { children: [
									/* @__PURE__ */ x.jsx("td", {
										className: "runs-pin-cell",
										children: /* @__PURE__ */ x.jsx("button", {
											type: "button",
											className: `button button-small ${n ? "button-active" : "button-secondary"}`,
											"aria-label": `${r} ${t.name} (${t.uid})`,
											disabled: t.namespace !== e.namespace || !t.uid,
											onClick: () => {
												n ? te(null) : j ? P(t) : te(t);
											},
											children: r
										})
									}),
									/* @__PURE__ */ x.jsxs("td", { children: [/* @__PURE__ */ x.jsx("button", {
										className: "application-name",
										onClick: () => A(t),
										children: t.name
									}), /* @__PURE__ */ x.jsx("div", {
										className: "application-meta mono",
										children: t.app_id || t.driver_pod
									})] }),
									/* @__PURE__ */ x.jsx("td", { children: /* @__PURE__ */ x.jsx(nt, { status: t.status }) }),
									/* @__PURE__ */ x.jsx("td", { children: Cr(t) }),
									/* @__PURE__ */ x.jsx("td", { children: Sr(t.first_seen) }),
									/* @__PURE__ */ x.jsx("td", { children: Sr(t.last_seen) })
								] }, `${t.namespace}/${t.uid}`);
							}) })
						]
					})
				}),
				/* @__PURE__ */ x.jsxs("div", {
					className: "table-footer",
					children: [/* @__PURE__ */ x.jsxs("span", { children: [
						y.length,
						" recorded ",
						y.length === 1 ? "run" : "runs",
						" loaded"
					] }), S && /* @__PURE__ */ x.jsx("button", {
						className: "button button-secondary",
						disabled: w,
						onClick: () => void se(S),
						children: w ? "Loading…" : "Load more"
					})]
				})
			]
		}),
		j && ne && /* @__PURE__ */ x.jsx(Tr, {
			pinned: j,
			other: ne,
			onClose: () => P(null)
		}),
		k && /* @__PURE__ */ x.jsxs(N, {
			title: k.name,
			onClose: () => A(null),
			children: [
				/* @__PURE__ */ x.jsx("p", {
					className: "notice",
					children: "This is a recorded snapshot. A missing pod does not establish that its application failed."
				}),
				/* @__PURE__ */ x.jsx("dl", {
					className: "run-details",
					children: [
						["Run identity", k.uid],
						["Namespace", k.namespace],
						["Application ID", k.app_id],
						["Driver pod", k.driver_pod],
						["Last status", k.status],
						["Image", k.image],
						["Spark version", k.spark_version],
						["Created", Sr(k.created_at)],
						["First seen", Sr(k.first_seen)],
						["Last seen", Sr(k.last_seen)],
						["No longer observed since", Sr(k.disappeared_at)]
					].map(([e, t]) => /* @__PURE__ */ x.jsxs("div", { children: [/* @__PURE__ */ x.jsx("dt", { children: e }), /* @__PURE__ */ x.jsx("dd", { children: t || "—" })] }, e))
				}),
				!e.embedded && !k.disappeared_at && k.app_id && k.driver_pod && k.uid && /* @__PURE__ */ x.jsx("div", {
					className: "dialog-actions",
					children: /* @__PURE__ */ x.jsxs("a", {
						className: "button button-secondary",
						href: c(e, {
							namespace: k.namespace,
							app_id: k.app_id,
							driver_pod: k.driver_pod,
							driver_uid: k.uid
						}),
						children: ["Check live driver ", /* @__PURE__ */ x.jsx(M, { name: "arrow" })]
					})
				})
			]
		})
	] }) : /* @__PURE__ */ x.jsxs("div", {
		className: "empty-state",
		role: "status",
		children: [/* @__PURE__ */ x.jsx("h1", { children: "Run history is not available" }), /* @__PURE__ */ x.jsx("p", { children: "Ask the service administrator to enable the metadata recorder." })]
	});
}
function ei({ config: e, transport: t, Submit: n, RunView: i, ConnectServers: o, Resources: s, namespaceEditable: c = e.namespaceEditable ?? !0 }) {
	let l = r.useMemo(() => t ?? m({ basePath: e.basePath }), [t, e.basePath]), [u, d] = r.useState({
		view: e.view,
		namespace: e.namespace,
		appId: e.appId,
		driverUid: e.driverUid
	});
	r.useEffect(() => {
		d({
			view: e.view,
			namespace: e.namespace,
			appId: e.appId,
			driverUid: e.driverUid
		});
	}, [
		e.view,
		e.namespace,
		e.appId,
		e.driverUid
	]);
	let f = r.useRef(null), p = r.useRef(!1), h = r.useRef(void 0), [g, _] = r.useState();
	r.useEffect(() => {
		p.current && (p.current = !1, f.current?.querySelector("h1")?.focus());
	}, [u.view]);
	let v = {
		...e,
		...u
	};
	function y(t) {
		if (d((e) => ({
			...e,
			namespace: t
		})), !e.embedded) {
			let e = new URL(window.location.href);
			e.searchParams.set("namespace", t), window.history.replaceState(window.history.state, "", e);
		}
	}
	return /* @__PURE__ */ x.jsxs("div", {
		className: `spark-console ${e.embedded ? "console-embedded" : "console-standalone"}`,
		children: [!e.embedded && /* @__PURE__ */ x.jsxs("aside", {
			className: "console-sidebar",
			"aria-label": "Console navigation",
			children: [
				/* @__PURE__ */ x.jsxs("a", {
					className: "brand",
					href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(u.namespace)}`),
					children: [/* @__PURE__ */ x.jsx(ne, {}), /* @__PURE__ */ x.jsxs("span", { children: ["spark", /* @__PURE__ */ x.jsx("span", {
						className: "brand-subtitle",
						children: "ON KUBERNETES"
					})] })]
				}),
				/* @__PURE__ */ x.jsx("div", {
					className: "sidebar-section-label",
					children: "WORKSPACE"
				}),
				/* @__PURE__ */ x.jsxs("nav", { children: [
					/* @__PURE__ */ x.jsxs("a", {
						className: `sidebar-link ${["apps", "run"].includes(u.view) ? "sidebar-link-active" : ""}`,
						"aria-current": ["apps", "run"].includes(u.view) ? "page" : void 0,
						href: a(e.basePath, `/webserver/apps?namespace=${encodeURIComponent(u.namespace)}`),
						children: [/* @__PURE__ */ x.jsx(M, { name: "grid" }), "Applications"]
					}),
					e.runsEnabled && /* @__PURE__ */ x.jsxs("a", {
						className: `sidebar-link ${u.view === "runs" ? "sidebar-link-active" : ""}`,
						"aria-current": u.view === "runs" ? "page" : void 0,
						href: a(e.basePath, `/webserver/runs?namespace=${encodeURIComponent(u.namespace)}`),
						children: [/* @__PURE__ */ x.jsx(M, { name: "layers" }), "Recorded runs"]
					}),
					[[
						"submit",
						"Submit job",
						"play",
						e.submissionEnabled && n
					], [
						"connect",
						"Spark Connect",
						"terminal",
						e.connectEnabled && o
					]].map(([t, n, r, i]) => i && /* @__PURE__ */ x.jsxs("a", {
						className: `sidebar-link ${u.view === t ? "sidebar-link-active" : ""}`,
						"aria-current": u.view === t ? "page" : void 0,
						href: a(e.basePath, `/webserver/${t}?namespace=${encodeURIComponent(u.namespace)}`),
						children: [/* @__PURE__ */ x.jsx(M, { name: r }), n]
					}, t)),
					u.view === "logs" && /* @__PURE__ */ x.jsxs("span", {
						className: "sidebar-link sidebar-link-active",
						"aria-current": "page",
						children: [/* @__PURE__ */ x.jsx(M, { name: "terminal" }), "Driver logs"]
					})
				] }),
				/* @__PURE__ */ x.jsxs("div", {
					className: "sidebar-footer",
					children: [/* @__PURE__ */ x.jsxs("span", {
						className: "sidebar-status",
						children: [/* @__PURE__ */ x.jsx(M, { name: "layers" }), "Kubernetes console"]
					}), /* @__PURE__ */ x.jsxs("span", {
						className: "sidebar-version",
						children: ["v", e.version]
					})]
				})
			]
		}), /* @__PURE__ */ x.jsxs("main", {
			className: "console-main",
			children: [/* @__PURE__ */ x.jsx("div", {
				className: "console-content",
				ref: f,
				children: !e.embedded && u.view === "run" && i ? /* @__PURE__ */ x.jsx(i, {
					config: v,
					transport: l
				}, JSON.stringify(e.run)) : !e.embedded && u.view === "submit" && e.submissionEnabled && n ? /* @__PURE__ */ x.jsx(n, { config: v }) : !e.embedded && u.view === "connect" && e.connectEnabled && o ? /* @__PURE__ */ x.jsx(o, {
					config: v,
					onNamespaceChange: y
				}) : u.view === "runs" ? /* @__PURE__ */ x.jsx(Er, {
					config: v,
					transport: l,
					namespaceEditable: c,
					onNamespaceChange: y
				}) : u.view === "logs" ? /* @__PURE__ */ x.jsx(br, {
					config: v,
					transport: l,
					onBack: function() {
						p.current = !0, _(h.current), d({
							view: "apps",
							namespace: u.namespace,
							appId: void 0,
							driverUid: void 0
						});
					}
				}) : /* @__PURE__ */ x.jsx(at, {
					Resources: s,
					restoreLogsFor: g,
					onFocusRestored: () => _(void 0),
					config: v,
					transport: l,
					namespaceEditable: c,
					onOpenLogs: function(t) {
						p.current = !0, h.current = t.app_id, d({
							view: "logs",
							namespace: t.namespace || e.namespace,
							appId: t.app_id,
							driverUid: t.driver_uid ?? void 0
						});
					},
					onNamespaceChange: y
				})
			}), /* @__PURE__ */ x.jsxs("footer", {
				className: "console-footer",
				children: [/* @__PURE__ */ x.jsx("span", { children: "Spark on Kubernetes" }), /* @__PURE__ */ x.jsxs("a", {
					href: "https://hussein.awala.fr/spark-on-k8s/",
					target: "_blank",
					rel: "noopener noreferrer",
					children: ["Documentation", /* @__PURE__ */ x.jsx(M, { name: "external" })]
				})]
			})]
		})]
	});
}
// src/standalone.tsx
var ti = document.getElementById("spark-console-root"), ni = document.getElementById("spark-console-config");
if (ti && ni) {
	let e = JSON.parse(ni.textContent || "{}");
	mr.createRoot(ti).render(/* @__PURE__ */ x.jsx(
		// src/SparkConsole.tsx
		function(e) {
			try {
				a(e.config.basePath, "/");
			} catch {
				return /* @__PURE__ */ x.jsx("div", {
					className: "spark-console console-embedded",
					children: /* @__PURE__ */ x.jsx("div", {
						className: "console-content",
						children: /* @__PURE__ */ x.jsx("p", {
							role: "alert",
							children: "The console base path is invalid. Check the deployment configuration."
						})
					})
				});
			}
			return /* @__PURE__ */ x.jsx(ei, { ...e });
		},
		{
			RunView: function({ config: e, transport: t }) {
				return !e.run || e.run.namespace !== e.namespace || e.embedded ? /* @__PURE__ */ x.jsx("p", {
					role: "alert",
					children: "This run link is incomplete."
				}) : /* @__PURE__ */ x.jsx(Et, {
					config: e,
					run: e.run,
					transport: t
				}, c(e, e.run));
			},
			ConnectServers: function(e) {
				let { config: t } = e;
				return !t.connectEnabled || t.embedded ? /* @__PURE__ */ x.jsx("p", {
					role: "status",
					children: "Spark Connect is unavailable."
				}) : /* @__PURE__ */ x.jsx(or, { ...e }, JSON.stringify([t.basePath, t.namespace]));
			},
			Submit: function({ config: e }) {
				return e.embedded || !e.submissionEnabled ? null : /* @__PURE__ */ x.jsx(wn, { config: e }, JSON.stringify([
					e.basePath,
					e.namespace,
					e.namespaceEditable,
					e.namespaces
				]));
			},
			Resources: St,
			config: e
		}
	));
}
