(() => {
  const all = document.querySelector('input[name="all_types"]');
  if (!all) return;
  const types = Array.from(all.form.querySelectorAll('input[name="types"]'));
  const sync = () => { all.checked = types.every(box => box.checked); };
  all.addEventListener('change', () => {
    types.forEach(box => { box.checked = all.checked; });
  });
  types.forEach(box => box.addEventListener('change', sync));
  sync();
  all.form.querySelectorAll('[data-field]').forEach(box => {
    const field = document.getElementById(box.dataset.field);
    const example = field.placeholder;
    function update() {
      box.checked = !field.value.trim();
      field.placeholder = box.checked ? 'All' : example;
    }
    box.addEventListener('change', () => {
      if (box.checked) {
        field.value = '';
        update();
      } else {
        field.placeholder = example;
        field.focus();
      }
    });
    field.addEventListener('input', update);
    field.addEventListener('blur', update);
    update();
  });
})();
(() => {
  const button = document.getElementById('enable-push');
  if (!button) return;
  const report = document.getElementById('push-report');
  if (!('serviceWorker' in navigator && 'PushManager' in window && 'Notification' in window)) {
    button.disabled = true;
    report.textContent = 'Use a browser that supports Web Push. On iPhone, add this page to your Home Screen first.';
    return;
  }
  button.onclick = async () => {
    button.disabled = true;
    try {
      if (await Notification.requestPermission() !== 'granted') {
        report.textContent = 'Allow notifications in your browser settings to continue.';
        return;
      }
      const reg = await navigator.serviceWorker.register('/alerts-worker.js',{scope:'/alerts'});
      for(let i=0; !reg.active && i<50; i++) await new Promise(resolve=>setTimeout(resolve,100));
      const key = button.dataset.key.replace(/-/g,'+').replace(/_/g,'/');
      const bytes = Uint8Array.from(atob(key),c=>c.charCodeAt(0));
      const sub = await reg.pushManager.getSubscription() ||
          await reg.pushManager.subscribe({userVisibleOnly:true,applicationServerKey:bytes});
      const data = new FormData(button.form);
      data.set('action','push');
      data.set('subscription',JSON.stringify(sub));
      const response = await fetch('/alerts',{method:'POST',body:data});
      if (!response.ok) throw Error('Subscription unavailable');
      location.assign('/alerts');
    } catch {
      report.textContent = 'Could not connect this browser. Check permission and disconnect any other JobEntra account using this browser.';
    } finally {
      button.disabled = false;
    }
  };
})();

const reveal = document.getElementById('show-password');
if (reveal) {
  reveal.parentElement.hidden = false;
  reveal.addEventListener('change', () => {
    for (const input of reveal.form.querySelectorAll('[name=password], [name=confirm_password]')) {
      input.type = reveal.checked ? 'text' : 'password';
    }
  });
}
(() => {
 let draft;
 try{draft=JSON.parse(sessionStorage.getItem("rj:draft")||"null")}catch{}
 if(!draft)return;
 const field=document.getElementById('keywords');
 if(!field)return;
 const use=document.createElement('button');
 use.type="button";use.className="draft";use.textContent="Use my search as alert preferences";
 field.form.prepend(use);
 use.onclick=()=>{
  for(const name of ["keywords","locations","sectors"]){
   const input=document.getElementById(name);input.value=draft[name]||"";
   input.dispatchEvent(new Event('input'));
  }
  const boxes=Array.from(field.form.querySelectorAll('[name=types]'));
  boxes.forEach(b=>b.checked=!draft.types||draft.types===b.value);
  boxes[0]?.dispatchEvent(new Event('change'));
  sessionStorage.removeItem('rj:draft');use.remove();
  field.focus();
 };
})();

// Keep the original links and POST forms intact, including their CSRF tokens.
function accountTable(rows, labels, caption, cells) {
  if (!rows.length) return;
  const table = document.createElement('table');
  table.className = 'account-table';
  table.createCaption().textContent = caption;
  const header = table.createTHead().insertRow();
  for (const label of labels) {
    const th = document.createElement('th');
    th.scope = 'col';
    th.textContent = label;
    header.append(th);
  }
  rows[0].before(table);
  const body = table.createTBody();
  for (const item of rows) {
    const row = body.insertRow();
    for (const group of cells(item)) row.insertCell().append(...group);
    if (item.parentNode !== null && !table.contains(item)) item.remove();
  }
}
const posting = document.querySelector('#employers');
if (posting) {
  const entries = Array.from(posting.querySelectorAll('input[name="submission_id"]'), input => input.form);
  accountTable(entries, ['Vacancy', 'Status', 'Action'], 'Your submissions', form => {
    const text = form.querySelector('p');
    const [title, status] = text.textContent.split(/ · (?=[^·]+$)/);
    text.remove();
    return [[title], [status || ''], [form]];
  });
  if (!entries.length) {
    const empty = document.createElement('p');
    empty.textContent = 'No vacancies submitted yet.';
    posting.append(empty);
  }
}
for (const group of document.querySelectorAll('#matches, #matches details')) {
  accountTable(Array.from(group.querySelectorAll(':scope > article')), ['Vacancy', 'Employer and location'],
    group.id ? 'Matching jobs' : 'More matches', item => {
      const info = item.querySelector('p');
      info.remove();
      return [[...item.childNodes], [info]];
    });
}
