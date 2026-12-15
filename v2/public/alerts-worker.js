self.addEventListener('push',event=>{
  const count = event.data.json().count;
  event.waitUntil(self.registration.showNotification('RwandaJobs', {
    body: count + (count===1 ? ' new job matches' : ' new jobs match') + ' your preferences.',
    tag:'rwandajobs'
  }));
});
self.addEventListener('notificationclick',event=>{
  event.notification.close();
  event.waitUntil(self.clients.openWindow('/alerts#matches'));
});
