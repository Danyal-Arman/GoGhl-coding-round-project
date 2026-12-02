import { useEffect, useRef, useState, type FormEvent } from 'react';

type Membership = { id: string; role: 'admin' | 'agent' };
type User = { sub: string; workspaces: Membership[] };
type Conversation = {
  contact: string;
  assignee?: string | null;
  status?: string;
  updated_at?: string;
};
type Message = {
  id: string;
  direction: string;
  text: string;
  status: string;
  created_at: string;
};

async function json<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, init);
  if (!response.ok) throw new Error(`${response.status} ${response.statusText}`);
  return response.json() as Promise<T>;
}

export function App() {
  const [user, setUser] = useState<User | null>(null);
  const [workspace, setWorkspace] = useState('');
  const [conversations, setConversations] = useState<Conversation[]>([]);
  const [contact, setContact] = useState('');
  const [messages, setMessages] = useState<Message[]>([]);
  const [reply, setReply] = useState('');
  const [connection, setConnection] = useState('connecting');
  const [error, setError] = useState('');
  const lastSeq = useRef(0);
  const selectedContact = useRef('');

  useEffect(() => {
    let active = true;
    json<User>('/api/me')
      .then((currentUser) => {
        if (!active) return;
        setUser(currentUser);
        setWorkspace(currentUser.workspaces[0]?.id ?? '');
      })
      .catch((cause: unknown) => {
        if (active && !(cause instanceof Error && cause.message.startsWith('401'))) {
          setError(String(cause));
        }
      });
    return () => {
      active = false;
    };
  }, []);

  useEffect(() => {
    selectedContact.current = contact;
    setMessages([]);
    if (!workspace || !contact) return;
    let active = true;
    json<{ messages: Message[] }>(
      `/api/conversations/${encodeURIComponent(contact)}/messages?workspace=${encodeURIComponent(workspace)}`,
    )
      .then((result) => {
        if (active) setMessages(result.messages);
      })
      .catch((cause: unknown) => {
        if (active) setError(String(cause));
      });
    return () => {
      active = false;
    };
  }, [contact, workspace]);

  useEffect(() => {
    if (!user || !workspace) return;
    let active = true;
    const refresh = async (): Promise<void> => {
      const result = await json<{ conversations: Conversation[] }>(
        `/api/conversations?workspace=${encodeURIComponent(workspace)}`,
      );
      if (!active) return;
      setConversations(result.conversations);
      if (!selectedContact.current && result.conversations[0]) {
        setContact(result.conversations[0].contact);
      }
    };
    void refresh().catch((cause: unknown) => setError(String(cause)));
    return () => {
      active = false;
    };
  }, [user, workspace]);

  useEffect(() => {
    if (!user || !workspace) return;
    let active = true;
    let retryTimer: number | undefined;
    let retryDelay = 500;
    let socket: WebSocket;
    const connect = (): void => {
      const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      socket = new WebSocket(
        `${protocol}//${window.location.host}/ws?workspace=${encodeURIComponent(workspace)}&after=${lastSeq.current}`,
      );
      socket.onopen = () => {
        retryDelay = 500;
        setConnection('connected');
      };
      socket.onmessage = (event: MessageEvent<string>) => {
        try {
          const frame: { seq?: unknown } = JSON.parse(event.data);
          if (typeof frame.seq === 'number' && Number.isSafeInteger(frame.seq)) {
            lastSeq.current = Math.max(lastSeq.current, frame.seq);
          }
          void json<{ conversations: Conversation[] }>(
            `/api/conversations?workspace=${encodeURIComponent(workspace)}`,
          )
            .then((result) => setConversations(result.conversations))
            .catch((cause: unknown) => setError(String(cause)));
          if (selectedContact.current) {
            void json<{ messages: Message[] }>(
              `/api/conversations/${encodeURIComponent(selectedContact.current)}/messages?workspace=${encodeURIComponent(workspace)}`,
            )
              .then((result) => setMessages(result.messages))
              .catch((cause: unknown) => setError(String(cause)));
          }
        } catch {
          setError('Received an invalid WebSocket event');
        }
      };
      socket.onclose = () => {
        if (!active) return;
        setConnection('reconnecting');
        retryTimer = window.setTimeout(connect, retryDelay);
        retryDelay = Math.min(retryDelay * 2, 10_000);
      };
      socket.onerror = () => socket.close();
    };
    lastSeq.current = 0;
    connect();
    return () => {
      active = false;
      if (retryTimer !== undefined) window.clearTimeout(retryTimer);
      socket.close();
    };
  }, [user, workspace]);

  const selected = conversations.find((conversation) => conversation.contact === contact);

  async function act(action: 'claim' | 'close' | 'reopen'): Promise<void> {
    if (!contact) return;
    try {
      await json(`/api/conversations/${encodeURIComponent(contact)}/${action}?workspace=${encodeURIComponent(workspace)}`, {
        method: 'POST',
      });
      setError('');
      const result = await json<{ conversations: Conversation[] }>(
        `/api/conversations?workspace=${encodeURIComponent(workspace)}`,
      );
      setConversations(result.conversations);
    } catch (cause) {
      setError(String(cause));
    }
  }

  async function sendReply(event: FormEvent<HTMLFormElement>): Promise<void> {
    event.preventDefault();
    if (!contact || !reply.trim()) return;
    try {
      await json(`/api/conversations/${encodeURIComponent(contact)}/reply?workspace=${encodeURIComponent(workspace)}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ text: reply }),
      });
      setReply('');
      setError('');
      const result = await json<{ messages: Message[] }>(
        `/api/conversations/${encodeURIComponent(contact)}/messages?workspace=${encodeURIComponent(workspace)}`,
      );
      setMessages(result.messages);
    } catch (cause) {
      setError(String(cause));
    }
  }

  if (!user) {
    return (
      <main>
        <h1>Switchboard</h1>
        {error ? <p role="alert">{error}</p> : null}
        <button onClick={() => window.location.assign('/auth/login')}>Log in</button>
      </main>
    );
  }

  return (
    <main>
      <h1>Switchboard</h1>
      <p>Signed in as {user.sub} · Live updates: {connection}</p>
      <label>
        Workspace{' '}
        <select value={workspace} onChange={(event) => {
          setWorkspace(event.target.value);
          setContact('');
          lastSeq.current = 0;
        }}>
          {user.workspaces.map((membership) => (
            <option key={membership.id} value={membership.id}>{membership.id}</option>
          ))}
        </select>
      </label>
      {error ? <p role="alert">{error}</p> : null}
      <h2>Inbox</h2>
      {conversations.length === 0 ? <p>No conversations yet.</p> : null}
      <ul>
        {conversations.map((conversation) => (
          <li key={conversation.contact}>
            <button onClick={() => setContact(conversation.contact)}>
              {conversation.contact}{conversation.assignee ? ` · assigned to ${conversation.assignee}` : ' · unclaimed'}
              {conversation.status === 'closed' ? ' · closed' : ''}
            </button>
          </li>
        ))}
      </ul>
      <section>
        <h2>{contact || 'Select a conversation'}</h2>
        {selected ? <p>Status: {selected.status ?? 'open'} · Assignee: {selected.assignee ?? 'unclaimed'}</p> : null}
        {contact ? (
          <>
            <button onClick={() => void act('claim')}>Claim</button>{' '}
            <button onClick={() => void act('close')}>Close</button>{' '}
            <button onClick={() => void act('reopen')}>Reopen</button>
            <ol>
              {messages.map((message) => (
                <li key={message.id}>
                  <strong>{message.direction}</strong>: {message.text} ({message.status})
                </li>
              ))}
            </ol>
            <form onSubmit={(event) => void sendReply(event)}>
              <label>
                Reply{' '}
                <textarea value={reply} onChange={(event) => setReply(event.target.value)} />
              </label>{' '}
              <button type="submit" disabled={!reply.trim()}>Send</button>
            </form>
          </>
        ) : null}
      </section>
    </main>
  );
}
